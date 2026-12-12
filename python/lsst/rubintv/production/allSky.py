# This file is part of rubintv_production.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

from __future__ import annotations

import logging
import os
import shlex
import subprocess
import time
from time import sleep
from typing import TYPE_CHECKING, Iterable

import matplotlib.font_manager
from PIL import Image
from PIL.ExifTags import TAGS

from lsst.summit.utils.dateTime import dayObsIntToString, getCurrentDayObsDatetime, getCurrentDayObsInt
from lsst.utils.iteration import ensure_iterable

from .formatters import FakeExposureRecord, expRecordToUploadFilename
from .predicates import hasDayRolledOver, raiseIf
from .uploaders import MultiUploader, Uploader

try:
    from google.cloud import storage

    HAS_GOOGLE_STORAGE = True
except ImportError:
    HAS_GOOGLE_STORAGE = False

if TYPE_CHECKING:
    from logging import Logger

    from lsst.rubintv.production.locationConfig import LocationConfig

__all__ = ["DayAnimator", "AllSkyMovieChannel", "dayObsFromDirName", "cleanupAllSkyIntermediates"]

_LOG = logging.getLogger(__name__)

SEQNUM_MAX = 99999

# The crop, caption and compass positions in _convertAndAnnotate() were laid
# out for the Canon EOS 5D Mark IV's medium JPEG. Images of any other size are
# rescaled onto this geometry first, so a camera with a different sensor
# resolution (e.g. the Canon EOS R6 Mark III's 6960x4640) lines up the same.
ALL_SKY_REFERENCE_WIDTH = 4464
ALL_SKY_REFERENCE_HEIGHT = 2976
# Extra magnification for images not already at the reference size. 1.0 keeps
# the lens's own framing: the R6 Mark III's EF 8-15mm at 8 mm shows the whole
# fisheye circle inside the crop. 1.18 reproduces the 5D Mark IV's framing at
# 9 mm, which clipped the circle at the edges of the crop.
ALL_SKY_EXTRA_ZOOM = 1.0


def _createWritableDir(path: str) -> None:
    """Create a writeable directory with the specified path.

    Parameters
    ----------
    path : `str`
        The path to create.

    Raises
    ------
    RuntimeError
        Raised if the path either can't be created, or exists and is not
        writeable.
    """
    try:
        os.makedirs(path, exist_ok=True)
    except Exception as e:
        raise RuntimeError(f"Error creating/accessing output path {path}") from e
    if not os.access(path, os.W_OK):
        raise RuntimeError(f"Output path {path} is not writable.")


def dayObsFromDirName(fullDirName: str, logger: Logger) -> tuple[int, str] | tuple[None, None]:
    """Get the dayObs from the directory name.

    Parses the directory path, returning the dayObs as an int and a string if
    possible, otherwise (None, None) should it fail, to allow directories to be
    easily skipped.

    Paths look like "/lsstdata/offline/allsky/storage/ut220503".

    Not used in this code, but useful in notebooks/when regenerating historical
    data.

    Parameters
    ----------
    fullDirName : `str`
        The full directory name.
    logger : `logging.logger`
        The logger.

    Returns
    -------
    dayObsInt, dayObsStr : `tuple` of `int, str`
        The dayObs as an int and a str, or ``None, None`` is parsing failed.
    """
    dirname = os.path.basename(fullDirName)
    dirname = dirname.replace("ut", "")
    try:
        # days are of the format YYMMDD, make it YYYYMMDD
        dirname = "20" + dirname
        dayObsInt = int(dirname)
        dayObsStr = dayObsIntToString(dayObsInt)
        return dayObsInt, dayObsStr
    except Exception:
        logger.warning(f"Failed to parse directory name {fullDirName}")
        return None, None


def getAnnotateFontPath(logger: Logger | None = None) -> str | None:
    """Get a TTF font path suitable for ImageMagick's ``-annotate`` operator.

    Prefers Ubuntu-Bold (to keep the look of the legacy all-sky output) but
    falls back to any TTF that matplotlib can discover. Without the fallback,
    `_convertAndAnnotate` breaks on hosts where the Ubuntu font isn't
    installed but other system fonts are -- ImageMagick's compiled-in
    default font path isn't guaranteed to exist on macOS Homebrew builds or
    on minimal RHEL/AlmaLinux images, so passing no ``-font`` at all is not
    a safe fallback.

    Parameters
    ----------
    logger : `logging.logger`, optional
        The logger.

    Returns
    -------
    fontPath : `str` or `None`
        The path to a usable TTF font, or ``None`` if no TTF fonts are
        discoverable at all.
    """
    if not logger:
        logger = _LOG.getChild("getAnnotateFontPath")

    fontPaths = matplotlib.font_manager.findSystemFonts(fontpaths=None, fontext="ttf")
    if not fontPaths:
        logger.warning("No TTF fonts discoverable via matplotlib; ImageMagick -annotate will likely fail")
        return None

    ubuntuBold = sorted(f for f in fontPaths if "Ubuntu-B." in f)
    if ubuntuBold:
        if len(ubuntuBold) > 1:
            logger.warning("Found multiple Ubuntu-Bold candidates, picking the first: %s", ubuntuBold[0])
        return ubuntuBold[0]

    fallback = sorted(fontPaths)[0]
    logger.warning(
        "Ubuntu-Bold font not found; falling back to %s for ImageMagick -annotate. "
        "The all-sky still annotations will not match the legacy look.",
        fallback,
    )
    return fallback


def getDateTimeFromExif(filename: str, logger: Logger | None = None) -> tuple[str, str]:
    """Get the image date and time from the exif data.

    Parameters
    ----------
    filename : `str`
        The filename to get the exif data from.
    logger : `logging.logger`
        The logger, created if needed and not supplied.

    Returns
    -------
    dateStr, timeStr : `tuple` of `str`
        The date and time strings, or two empty strings if parsing failed.
    """
    tagMap = {v: k for k, v in TAGS.items()}

    with Image.open(filename) as img:
        exifData = img.getexif()
        tagNum = tagMap["DateTime"]
        dateTimeStr = exifData.get(tagNum)
        if dateTimeStr:
            # dateTimeStr comes out like "2021:08:17 06:57:00"
            dateStr, timeStr = dateTimeStr.split(" ")
            year, month, day = dateStr.split(":")
            dateStr = f"{year}-{month}-{day}"
            return dateStr, timeStr
        else:
            if not logger:  # only create if needed
                logger = _LOG.getChild("getDateTimeFromExif")
            logger.warning(f"Failed to get DateTime from exif data in {filename}")
    return "", ""


def _getRescaleArgs(width: int, height: int, extraZoom: float = ALL_SKY_EXTRA_ZOOM) -> list[str]:
    """Get the ImageMagick arguments that bring an all sky image onto the
    reference geometry assumed by the crop and annotation positions.

    The image is scaled so that its height matches the reference height,
    times ``extraZoom``, then cropped (or padded with black) about its centre
    to the reference size. Images already at the reference size are left
    untouched, whatever ``extraZoom`` is.

    Parameters
    ----------
    width : `int`
        The width of the input image, in pixels.
    height : `int`
        The height of the input image, in pixels.
    extraZoom : `float`, optional
        Extra magnification for images not at the reference size.

    Returns
    -------
    args : `list` [`str`]
        The ImageMagick arguments, empty if no rescaling is needed.
    """
    if (width, height) == (ALL_SKY_REFERENCE_WIDTH, ALL_SKY_REFERENCE_HEIGHT):
        return []
    scale = extraZoom * ALL_SKY_REFERENCE_HEIGHT / height
    newWidth = round(width * scale)
    newHeight = round(height * scale)
    return [
        f"-resize {newWidth}x{newHeight}!",
        "-background black",
        "-gravity center",
        f"-extent {ALL_SKY_REFERENCE_WIDTH}x{ALL_SKY_REFERENCE_HEIGHT}",
        "+gravity",  # the crop and annotation offsets that follow are from the top left
        "+repage",
    ]


def _convertAndAnnotate(inFilename: str, outFilename: str, textItems: Iterable[str] | None = None) -> None:
    """Convert an image file, cropping and stretching for correctly for use
    in the all sky cam TV channel.

    Images that aren't at the reference size (the 5D Mark IV's medium JPEG)
    are first rescaled onto it, so the crop and annotations land in the same
    place for every camera.

    Parameters
    ----------
    inFilename : `str`
        The input filename.
    outFilename : `str`
        The output filename.
    textItems : `Iterable` of `str`, optional
        Text items to add to the top left corner of the image. Each item is
        added on a new line, going down the image, in the order supplied.
    """
    imgSize = 2970
    xCrop = 747
    with Image.open(inFilename) as img:
        width, height = img.size
    cmd = [
        "convert",
        inFilename,
        *_getRescaleArgs(width, height),
        f"-crop {imgSize}x{imgSize}+{xCrop}+0",  # crops to square
        "-contrast-stretch .5%x.5%",  # approximately the same as 99.5% scale in ds9
    ]

    fontPath = getAnnotateFontPath()
    # shlex.quote so font paths with spaces (e.g. macOS "Arial Unicode.ttf")
    # survive the shell=True invocation below. Trailing space so the chunk
    # concatenates cleanly into the annotation command strings.
    fontStr = f"-font {shlex.quote(fontPath)} " if fontPath else ""

    if textItems:
        textItems = ensure_iterable(textItems)
        xLocation = 25
        yLocation = 100
        pointSize = 100
        _x = xLocation + xCrop
        for itemNum, item in enumerate(textItems):
            _y = (itemNum * 1.15 * pointSize) + yLocation
            annotationCommand = f'-pointsize {pointSize} -fill white {fontStr}-annotate +{_x}+{_y} "{item}"'
            cmd.append(annotationCommand)

    north = ("N", 2800, 1100)
    east = ("E", 1000, 120)
    south = ("S", 25, 2150)
    west = ("W", 2000, 2950)
    pointSize = 150

    for directionData in [north, east, south, west]:
        letter, x, y = directionData
        _x = x + xCrop
        _y = y
        annotationCommand = f'-pointsize {pointSize} -fill white {fontStr}-annotate +{_x}+{_y} "{letter}"'
        cmd.append(annotationCommand)

    cmd.append(outFilename)
    subprocess.check_call(r" ".join(cmd), shell=True)


def _imagesToMp4(indir: str, outfile: str, framerate: float, verbose: bool = False) -> None:
    """Create the movie with ffmpeg, from files.

    Parameters
    ----------
    indir : `str`
        The directory containing the files to animate.
    outfile : `str`
        The full path and filename for the output movie.
    framerate : `int`
        The framerate, in frames per second.
    verbose : `bool`
        Be verbose?
    """
    # NOTE: the order of ffmpeg arguments *REALLY MATTERS*.
    # Reorder them at your own peril!
    pathPattern = f'"{os.path.join(indir, "*.jpg")}"'
    if verbose:
        ffmpeg_verbose = "info"
    else:
        ffmpeg_verbose = "error"
    cmd = [
        "ffmpeg",
        "-v",
        ffmpeg_verbose,
        "-f",
        "image2",
        "-y",
        "-threads",
        "1",
        "-pattern_type glob",
        "-framerate",
        f"{framerate}",
        "-i",
        pathPattern,
        "-vcodec",
        "libx264",
        "-preset",
        "veryfast",
        "-b:v",
        "20000k",
        "-profile:v",
        "main",
        "-pix_fmt",
        "yuv420p",
        "-threads",  # "-threads 1" repeated deliberately: one for the decoder/demuxer, one for the encoder
        "1",
        "-r",
        f"{framerate}",
        os.path.join(outfile),
    ]

    subprocess.check_call(r" ".join(cmd), shell=True)


def _seqNumFromFilename(filename: str) -> int:
    """Get the seqNum from a filename.

    Parameters
    ----------
    filename : `str`
        The filename to get the seqNum from.

    Returns
    -------
    seqNum : `int`
        The seqNum.
    """
    # filenames look like /some/path/asc2204290657.jpg
    seqNumStr = os.path.basename(filename)[:-4][-4:]  # 0-padded 4 digit string
    seqNum = int(seqNumStr)
    return seqNum


def _getSortedSubDirs(path: str) -> list[str]:
    """Get an alphabetically sorted list of directories from a given path.

    Parameters
    ----------
    path : `str`
        The path to get the sorted subdirectories from.

    Returns
    -------
    dirs : `list` of `str`
        The sorted list of directories.
    """
    if not os.path.isdir(path):
        raise RuntimeError(f"Cannot get directories from {path}: it is not a path")
    dirs = os.listdir(path)
    return sorted([p for d in dirs if (os.path.isdir(p := os.path.join(path, d)))])


def _getFilesetFromDir(path: str, filetype: str = "jpg") -> set[str]:
    """Get a set of the files of a given type from a dir.

    Parameters
    ----------
    path : `str`
        The path to get the files from.
    filetype : `str`, optional
        The filetype.

    Returns
    -------
    files : `set` of `str`
        The set of files in the directory.
    """
    if not os.path.isdir(path):
        raise RuntimeError(f"Cannot get files from {path}: it is not a directory")
    files = [f for fname in os.listdir(path) if (os.path.isfile(f := os.path.join(path, fname)))]
    files = [f for f in files if f.endswith(filetype)]
    return set(files)


def cleanupAllSkyIntermediates(logger: Logger | None = None) -> None:
    """Delete all intermediate all-sky data products uploaded to GCS.

    Deletes all but the most recent static image, and all but the most recent
    intermediate movies, leaving all the historical _final movies.

    Parameters
    ----------
    logger : `logging.logger`, optional
        A logger, created if not supplied.
    """
    if not HAS_GOOGLE_STORAGE:
        from lsst.summit.utils.utils import GOOGLE_CLOUD_MISSING_MSG

        raise RuntimeError(GOOGLE_CLOUD_MISSING_MSG)

    if not logger:
        logger = _LOG.getChild("cleanup")

    client = storage.Client()
    bucket = client.get_bucket("rubintv_data")

    prefix = "all_sky_current"
    allsky_current_blobs = list(bucket.list_blobs(prefix=prefix))
    logger.info(f"Found {len(allsky_current_blobs)} blobs for {prefix}")
    names = [b.name for b in allsky_current_blobs]
    names = sorted(names)
    mostRecent = names[-1]
    to_delete = [b for b in allsky_current_blobs if b.name != mostRecent]
    logger.info(f"Will delete {len(to_delete)} of {len(allsky_current_blobs)} static all-sky images")
    logger.info(f"Will not delete most recent image: {mostRecent}")
    del allsky_current_blobs
    del names  # no bugs from above!
    bucket.delete_blobs(to_delete)

    prefix = "all_sky_movies"
    blobs = list(bucket.list_blobs(prefix=prefix))
    logger.info(f"Found {len(blobs)} total {prefix}")
    non_final_names = [b.name for b in blobs if b.name.find("final") == -1]
    logger.info(f"of which {len(non_final_names)} are not final movies")
    most_recent = sorted(non_final_names)[-1]
    non_final_names.remove(most_recent)
    non_final_blobs = [b for b in blobs if b.name in non_final_names]
    assert most_recent not in non_final_names
    assert len(non_final_names) == len(non_final_blobs)
    del blobs

    logger.info(f"Will delete {len(non_final_names)} movies")
    logger.info(f"Will not delete {most_recent}")
    bucket.delete_blobs(non_final_blobs)


class DayAnimator:
    """A class for creating all sky camera stills and animations for a single
    specified day.

    The run() method lasts until the dayObs rolls over, doing the file
    conversions and animations, and then returns.

    Set historical=True to not monitor the directory and dayObs values, and
    just process the entire directory as if it were complete. Skips
    intermediate uploading of stills, and just generates and uploads the final
    movie.

    Parameters
    ----------
    dayObsInt : `int`
        The dayObs, as an integer
    todaysDataDir : `str`
        The directory holding the raw jpgs for the day.
    outputImageDir : `str`
        The path to write the converted images out to. Need not exist, but must
        be creatable with write privileges.
    outputMovieDir : `str`
        The path to write the movies. Need not exist, but must be creatable
        with write privileges.
    epoUploader : `lsst.rubintv.production.Uploader`
        The uploader for sending images and movies to the EPO bucket.
    s3Uploader : `lsst.rubintv.production.MultiUploader`
        The uploader for sending images and movies to S3.
    channel : `str`
        The name of the channel. Must match a channel name in rubinTv.py.
    bucketName : `str`
        The name of the GCS bucket to upload to.
    historical : `bool`, optional
        Is this historical or live data?
    """

    FPS = 10
    DRY_RUN = False

    def __init__(
        self,
        *,
        dayObsInt: int,
        todaysDataDir: str,
        outputImageDir: str,
        outputMovieDir: str,
        epoUploader: Uploader,
        s3Uploader: MultiUploader,
        channel: str,
        bucketName: str,
        historical: bool = False,
    ) -> None:
        self.dayObsInt = dayObsInt
        self.todaysDataDir = todaysDataDir
        self.outputImageDir = outputImageDir
        self.outputMovieDir = outputMovieDir
        self.epoUploader = epoUploader
        self.s3Uploader = s3Uploader
        self.channel = channel
        self.historical = historical
        self.log = _LOG.getChild("allSkyDayAnimator")

    def _getConvertedFilename(self, filename: str) -> str:
        """Get the filename and path to write the converted images to.

        Parameters
        ----------
        filename : `str`
            The filename to convert.

        Returns
        -------
        convertedFilename : `str`
            The converted filename.
        """
        return os.path.join(self.outputImageDir, os.path.basename(filename))

    def convertFiles(self, files: Iterable[str], forceRegen: bool = False) -> set[str]:
        """Convert a list of files using _convertJpgScale(), writing the
        converted files to self.outputImageDir.

        Parameters
        ----------
        files : `Iterable` of `str`
            The set of files to convert
        forceRegen : `bool`
            Recreate the files even if they exist?

        Returns
        -------
        files : `set`
            The files which were converted.
        """
        convertedFiles = set()
        for file in sorted(files):  # sort just helps debug
            outputFilename = self._getConvertedFilename(file)
            self.log.debug(f"Converting {file} to {outputFilename}")
            date, time = getDateTimeFromExif(file, logger=self.log)
            textItems = [date, time] if date or time else None
            if not self.DRY_RUN:
                if os.path.exists(outputFilename):
                    self.log.warning(f"Found already converted {outputFilename}")
                    if forceRegen:
                        _convertAndAnnotate(file, outputFilename, textItems=textItems)
                else:
                    _convertAndAnnotate(file, outputFilename, textItems=textItems)
            convertedFiles.add(file)
        return set(convertedFiles)

    def animateFilesAndUpload(self, isFinal: bool = True) -> None:
        """Animate all the files in self.outputImageDir and upload to GCS.

        If isFinal is False the filename will end with largest input seqNum in
        the animation. If isFinal is True then it will end with seqNum_final.

        Parameters
        ----------
        isFinal : `bool`, optional
            Is this a final animation?
        """
        files = sorted(_getFilesetFromDir(self.outputImageDir))
        lastfile = files[-1]
        seqNum = _seqNumFromFilename(lastfile)
        if isFinal:
            # TODO: remove this with DM-43413 as final is dealt with by the
            # new uploader. SEQNUM_MAX can probably go entirely
            seqNum = SEQNUM_MAX

        channel = "all_sky_movies"
        fakeDataCoord = FakeExposureRecord(seq_num=seqNum, day_obs=self.dayObsInt)
        uploadAsFilename = expRecordToUploadFilename(channel, fakeDataCoord, extension=".mp4", zeroPad=True)
        if isFinal:
            uploadAsFilename = uploadAsFilename.replace(str(SEQNUM_MAX), "final")
        creationFilename = os.path.join(self.outputMovieDir, uploadAsFilename)
        self.log.info(f"Creating movie from {self.outputImageDir} as {creationFilename}...")
        if not self.DRY_RUN:
            _imagesToMp4(self.outputImageDir, creationFilename, self.FPS)
            if not os.path.isfile(creationFilename):
                raise RuntimeError(f"Failed to find movie {creationFilename}")

        if not self.DRY_RUN:
            self.s3Uploader.uploadMovie(
                instrument="allsky",
                dayObs=self.dayObsInt,
                filename=creationFilename,
                seqNum=seqNum if not isFinal else None,
            )
            try:
                self.epoUploader.googleUpload(
                    self.channel, creationFilename, "all_sky_current.mp4", isLargeFile=True, isLiveFile=True
                )
            except Exception as e:
                self.log.exception(f"Failed to upload movie to EPO bucket: {e}")
        else:
            self.log.info(f"Would have uploaded {creationFilename} as {uploadAsFilename}")
        return

    def uploadLastStill(self, convertedFiles: Iterable[str]) -> None:
        """Upload the most recently created still image to GCS.

        Parameters
        ----------
        convertedFiles : `Iterable` of `str`
            The set of files from which to upload the most recent.
        """
        channel = "all_sky_current"
        sourceFilename = sorted(convertedFiles)[-1]
        sourceFilename = self._getConvertedFilename(sourceFilename)
        seqNum = _seqNumFromFilename(sourceFilename)
        fakeDataCoord = FakeExposureRecord(seq_num=seqNum, day_obs=self.dayObsInt)
        uploadAsFilename = expRecordToUploadFilename(channel, fakeDataCoord, extension=".jpg", zeroPad=True)
        self.log.debug(f"Uploading {sourceFilename} as {uploadAsFilename}")
        if not self.DRY_RUN:
            self.s3Uploader.uploadPerSeqNumPlot(
                instrument="allsky",
                plotName="stills",
                dayObs=self.dayObsInt,
                seqNum=seqNum,
                filename=sourceFilename,
            )
            try:
                self.epoUploader.googleUpload(
                    channel=channel,
                    sourceFilename=sourceFilename,
                    uploadAsFilename="all_sky_current.jpg",
                    isLiveFile=True,
                )
            except Exception as e:
                self.log.exception(f"Failed to upload still to EPO bucket: {e}")
        else:
            self.log.info(f"Would have uploaded {sourceFilename} as {uploadAsFilename}")

    def run(self, animationPeriod: float = 600) -> None:
        """The main entry point.

        Keeps watching for new files in self.todaysDataDir. Each time a new
        file lands it is converted and written out immediately. Then, once
        `animationPeriod` has elapsed, a new movie is created containing all
        stills from that current day and is uploaded to GCS.

        At the end of the day, any remaining images are converted, and a movie
        is uploaded with the filename ending seqNum_final, which gets added
        to the historical all sky movies on the frontend.

        Parameters
        ----------
        animationPeriod : `int` or `float`, optional
            How frequently to upload a new movie, in seconds.
        """
        if self.historical:  # all files are ready, so do it all in one go
            allFiles = _getFilesetFromDir(self.todaysDataDir)
            convertedFiles = self.convertFiles(allFiles)
            self.animateFilesAndUpload(isFinal=True)
            return

        convertedFiles = set()
        lastAnimationTime = time.time()

        while True:
            allFiles = _getFilesetFromDir(self.todaysDataDir)
            sleep(1)  # small sleep in case one of the files was being transferred when we listed it

            # convert any new files
            newFiles = list(allFiles - convertedFiles)

            if newFiles:
                newFiles = sorted(newFiles)
                # Never do more than 200 without making a movie along the way
                # This useful when restarting the service.
                if len(newFiles) > 200:
                    newFiles = newFiles[0:200]
                self.log.debug(f"Converting {len(newFiles)} images...")
                convertedFiles |= self.convertFiles(newFiles)
                self.uploadLastStill(convertedFiles)
            else:
                # we're up to speed, files are ~1/min so sleep for a bit
                self.log.debug("Sleeping 20s waiting for new files")
                sleep(20)

            # TODO: Add wait time message here for how long till next movie
            if newFiles and (time.time() - lastAnimationTime > animationPeriod):
                self.log.info(f"Starting periodic animation of {len(allFiles)} images.")
                self.animateFilesAndUpload(isFinal=False)
                lastAnimationTime = time.time()

            if hasDayRolledOver(self.dayObsInt):
                # final sweep for new images
                allFiles = _getFilesetFromDir(self.todaysDataDir)
                newFileSet = allFiles - convertedFiles
                convertedFiles |= self.convertFiles(newFileSet)
                self.uploadLastStill(convertedFiles)

                # make the movie and upload as final
                self.log.info(f"Starting final animation of {len(allFiles)} for {self.dayObsInt}")
                self.animateFilesAndUpload(isFinal=True)
                cleanupAllSkyIntermediates()
                return


class AllSkyMovieChannel:
    """Class for running the All Sky Camera channels on RubinTV.

    Throughout the day/night it monitors the rootDataPath for new directories.
    When a new day's data directory is created, a new DayAnimator is spawned.

    In the DayAnimator, when a new file lands, it re-stretches the file
    to improve the contrast, copying that restretched image to a directory for
    animation.

    As each new file is found it is added to the end of the movie, which is
    uploaded with its "seq_num" being the number of the final input image in
    the movie, such that new movies are picked up with the same logic as the
    other "current" channels on the front end.

    At the end of each day, the final movie crystallizes and is uploaded as
    _final.mp4 for use in the historical data section.

    Parameters
    ----------
    locationConfig : `lsst.rubintv.production.locationConfig.LocationConfig`
        The LocationConfig containing the relevant path items:
            ``allSkyRootDataPath`` : `str`
            Where to find the per-day data direcories.
            ``allSkyOutputPath`` : `str`
            Where to write the processed images and movies to.
    doRaise `bool`
        Raise on error?
    """

    def __init__(self, locationConfig: LocationConfig, doRaise: bool = False) -> None:
        self.locationConfig = locationConfig
        self.s3Uploader = MultiUploader()
        self.epoUploader = Uploader("epo_rubintv_data")
        self.log = _LOG.getChild("allSkyMovieMaker")
        self.channel = "all_sky_movies"
        self.doRaise = doRaise

        self.rootDataPath = self.locationConfig.allSkyRootDataPath
        if not os.path.exists(self.rootDataPath):
            raise RuntimeError(f"Root data path {self.rootDataPath} not found")

        self.outputRoot = self.locationConfig.allSkyOutputPath
        _createWritableDir(self.outputRoot)

    def getCurrentRawDataDir(self) -> str:
        """Get the raw data dir corresponding to the current dayObs.

        Returns
        -------
        path : `str`
            The raw data dir for today.
        """
        # NB lower case %y as dates are like YYMMDD
        today = getCurrentDayObsDatetime().strftime("%y%m%d")
        return os.path.join(self.rootDataPath, f"ut{today}")

    def runDay(self, dayObsInt: int, todaysDataDir: str) -> None:
        """Create a DayAnimator for the current day and run it.

        Parameters
        ----------
        dayObsInt : `int`
            The dayObs as an int.
        todaysDataDir : `str`
            The data dir containing the files for today.
        """
        outputMovieDir = os.path.join(self.outputRoot, str(dayObsInt))
        outputJpgDir = os.path.join(self.outputRoot, str(dayObsInt), "jpgs")
        _createWritableDir(outputMovieDir)
        _createWritableDir(outputJpgDir)
        self.log.info(f"Creating new day animator for {dayObsInt}")
        animator = DayAnimator(
            dayObsInt=dayObsInt,
            todaysDataDir=todaysDataDir,
            outputImageDir=outputJpgDir,
            outputMovieDir=outputMovieDir,
            epoUploader=self.epoUploader,
            s3Uploader=self.s3Uploader,
            channel=self.channel,
            bucketName=self.locationConfig.bucketName,
        )
        animator.run()

    def run(self) -> None:
        """The main entry point - start running the all sky camera TV channel.
        See class init docs for details.
        """
        mostRecentDir = None
        todaysDataDir = None
        dayObsInt = None
        while True:
            try:
                dirs = _getSortedSubDirs(self.rootDataPath)
                mostRecentDir = dirs[-1]
                todaysDataDir = self.getCurrentRawDataDir()
                dayObsInt = getCurrentDayObsInt()
                self.log.debug(f"mostRecentDir={mostRecentDir}, todaysDataDir={todaysDataDir}")
                if mostRecentDir == todaysDataDir:
                    self.log.info(f"Starting day's animation for {todaysDataDir}.")
                    self.runDay(dayObsInt, todaysDataDir)
                elif mostRecentDir < todaysDataDir:
                    self.log.info(f"Waiting 30s for {todaysDataDir} to be created...")
                    sleep(30)
                elif mostRecentDir > todaysDataDir:
                    raise RuntimeError("Running in the past but mode is not historical")
            except Exception as e:
                msg = (
                    "Error processing all sky data:\n"
                    f"mostRecentDir: {mostRecentDir}\n"
                    f"todaysDataDir: {todaysDataDir}\n"
                    f"dayObsInt: {dayObsInt}\n"
                )
                raiseIf(self.doRaise, e, self.log, msg)
