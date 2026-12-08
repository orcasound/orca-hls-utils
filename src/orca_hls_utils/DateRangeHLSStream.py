import math
import os
import shutil

# import sys
import time
from datetime import datetime, tzinfo
from pathlib import Path
from tempfile import TemporaryDirectory

import ffmpeg
import m3u8

# from botocore import UNSIGNED
# from botocore.config import Config
from pytz import timezone

from . import s3_utils, scraper


def get_readable_clipname(hydrophone_id, cliptime_utc):
    # cliptime is of the form 2020-09-27T00/16/55.677242Z
    cliptime_utc = timezone("UTC").localize(cliptime_utc)
    date = cliptime_utc.astimezone(timezone("US/Pacific"))
    date_format = "%Y_%m_%d_%H_%M_%S_%Z"
    clipname = date.strftime(date_format)
    return hydrophone_id + "_" + clipname, date


class DateRangeHLSStream:
    """
    stream_base = 'https://s3-us-west-2.amazonaws.com/streaming-orcasound-net/rpi_orcasound_lab' # noqa
    stream_base = 'https://s3-us-west-2.amazonaws.com/audio-orcasound-net/rpi_orcasound_lab' # noqa
    polling_interval = 60 sec
    start_unix_time
    end_unix_time
    wav_dir
    overwrite_output: allows ffmpeg to overwrite output, default is False
    real_time: if False, get data as soon as possible, if true wait for
               polling interval before pulling
    audio_offset: delay in seconds after stream_id before first audio
                  clip was started
    output_timezone: tzinfo used for clip timestamps and filenames,
                     defaults to UTC
    """

    def __init__(
        self,
        stream_base,
        polling_interval,
        start_unix_time,
        end_unix_time,
        wav_dir,
        overwrite_output=False,
        real_time=False,
        audio_offset=2,
        output_timezone=timezone("UTC"),
    ):
        """ """

        if not isinstance(output_timezone, tzinfo):
            raise TypeError("output_timezone must be a datetime.tzinfo")

        # Get all necessary data and create index
        self.stream_base = stream_base
        self.polling_interval_in_seconds = polling_interval
        self.start_unix_time = start_unix_time
        self.end_unix_time = end_unix_time
        self.wav_dir = wav_dir
        self.overwrite_output = overwrite_output
        self.real_time = real_time
        self.audio_offset = audio_offset
        self.output_timezone = output_timezone

        # Create wav dir if necessary
        Path(self.wav_dir).mkdir(parents=True, exist_ok=True)

        # query the stream base for all m3u8 files between the timestamps

        # split the stream base into bucket and folder
        # eg.
        # 'https://s3-us-west-2.amazonaws.com/streaming-orcasound-net/rpi_orcasound_lab' # noqa
        # would be split into s3_bucket = 'streaming-orcasound-net' and
        # folder_name = 'rpi_orcasound_lab'

        bucket_folder = self.stream_base.split(
            "https://s3-us-west-2.amazonaws.com/"
        )[1]
        tokens = bucket_folder.split("/")
        self.s3_bucket = tokens[0]
        self.folder_name = tokens[1]
        prefix = self.folder_name + "/hls/"

        # returns folder names corresponding to epochs, this grows as more
        # data is added, we should probably maintain a list of
        # hydrophone folders that exist
        all_hydrophone_folders = s3_utils.get_all_folders(
            self.s3_bucket, prefix=prefix
        )
        print(
            "Found {} folders in all for hydrophone".format(
                len(all_hydrophone_folders)
            )
        )

        self.valid_folders = s3_utils.get_folders_between_timestamp(
            all_hydrophone_folders, self.start_unix_time, self.end_unix_time
        )
        print("Found {} folders in date range".format(len(self.valid_folders)))

        self.current_folder_index = 0
        self.current_clip_start_time = self.start_unix_time
        self.is_end_of_stream = not self.valid_folders
        if self.valid_folders:
            self.current_clip_start_time = max(
                int(self.start_unix_time), self.valid_folders[0]
            )

    def _advance_to_next_folder(self):
        next_folder_index = self.current_folder_index + 1
        if next_folder_index >= len(self.valid_folders):
            self.is_end_of_stream = True
            return

        self.current_folder_index = next_folder_index
        self.current_clip_start_time = self.valid_folders[next_folder_index]

    def get_next_clip(self, current_clip_name=None):
        """Return a clip tuple or ``(None, None, None)`` when no clip is ready.

        After a no-clip result, use ``is_stream_over()`` to tell whether
        there is another folder to try.
        """
        if self.is_stream_over():
            return None, None, None

        # Get current folder
        current_folder = int(self.valid_folders[self.current_folder_index])

        # if real_time execution mode is specified
        if self.real_time:
            # sleep till enough time has elapsed

            now = datetime.utcnow()
            time_to_sleep = (current_clip_name - now).total_seconds()

            if time_to_sleep < 0:
                print("Issue with timing")

            if time_to_sleep > 0:
                time.sleep(time_to_sleep)

        # read in current m3u8 file
        # stream_url for the current AWS folder
        stream_url = "{}/hls/{}/live.m3u8".format(
            (self.stream_base), (current_folder)
        )
        stream_obj = m3u8.load(stream_url)
        num_total_segments = len(stream_obj.segments)
        if not num_total_segments:
            self._advance_to_next_folder()
            return None, None, None

        target_duration = round(
            sum([item.duration for item in stream_obj.segments])
            / num_total_segments,
            3,
        )
        num_segments_in_wav_duration = math.ceil(
            self.polling_interval_in_seconds / target_duration
        )

        # calculate the start index by computing the current time - start of
        # current folder
        time_since_folder_start = (
            int(self.current_clip_start_time) - current_folder
        )

        # Currently there is a delay between the stream_id time and
        # the actual start of the audio stream in the folder, so add
        # an offset here to compensate.
        time_since_folder_start -= self.audio_offset

        segment_start_index = math.ceil(
            time_since_folder_start / target_duration
        )
        segment_end_index = segment_start_index + num_segments_in_wav_duration

        if (
            segment_start_index >= num_total_segments
            or segment_end_index > num_total_segments
        ):
            self._advance_to_next_folder()
            return None, None, None

        # Compute the actual clip start from playlist segment indices,
        # matching HLSStream.py.  Returning the requested time
        # can be up to one polling interval (60s) off.
        end_seconds = (
            segment_end_index * target_duration
            + int(current_folder)
            + self.audio_offset
        )
        actual_start_seconds = end_seconds - self.polling_interval_in_seconds
        clip_start_datetime = datetime.fromtimestamp(
            int(round(actual_start_seconds)), self.output_timezone
        )
        clip_start_time = clip_start_datetime.strftime("%Y_%m_%d_%H_%M_%S")
        timezone_name = clip_start_datetime.strftime("%Z")
        clipname = "{}_{}".format(
            self.folder_name.replace("_", "-"), clip_start_time
        )
        if timezone_name:
            clipname = "{}_{}".format(clipname, timezone_name)

        # Can get the whole segment so update the clip_start_time for the next
        # clip
        # We do this before we actually do the pulling in case there is a
        # problem with this clip
        self.current_clip_start_time = (
            int(self.current_clip_start_time)
            + self.polling_interval_in_seconds
        )

        # Create tmp path to hold .ts segments
        with TemporaryDirectory() as tmp_path:
            os.makedirs(tmp_path, exist_ok=True)

            file_names = []
            for i in range(segment_start_index, segment_end_index):
                audio_segment = stream_obj.segments[i]
                base_path = audio_segment.base_uri
                file_name = audio_segment.uri
                audio_url = base_path + file_name
                try:
                    scraper.download_from_url(audio_url, tmp_path)
                    file_names.append(file_name)
                except Exception:
                    print("Skipping", audio_url, ": error.")

            # concatentate all .ts files
            hls_file = os.path.join(tmp_path, Path(clipname + ".ts"))
            with open(hls_file, "wb") as wfd:
                for f in file_names:
                    with open(os.path.join(tmp_path, f), "rb") as fd:
                        shutil.copyfileobj(fd, wfd)

            # read the concatenated .ts and write to wav
            audio_file = clipname + ".wav"
            wav_file_path = os.path.join(self.wav_dir, audio_file)
            stream = ffmpeg.input(os.path.join(tmp_path, Path(hls_file)))
            stream = ffmpeg.output(stream, wav_file_path)
            ffmpeg.run(
                stream, overwrite_output=self.overwrite_output, quiet=True
            )

        # If we're in demo mode, we need to fake timestamps to make it seem
        # like the date range is real-time
        if current_clip_name:
            clipname, _ = get_readable_clipname(
                self.folder_name.replace("_", "-"), current_clip_name
            )

            # rename wav file
            full_new_clip_path = os.path.join(self.wav_dir, clipname + ".wav")
            os.rename(wav_file_path, full_new_clip_path)
            wav_file_path = full_new_clip_path

            # change clip_start_time - this has to be in UTC so that the email
            # can be in PDT
            clip_start_time = current_clip_name.isoformat() + "Z"

        # Get new index
        return wav_file_path, clip_start_time, current_clip_name

    def is_stream_over(self):
        """Return whether the date range or its available folders are spent."""
        return self.is_end_of_stream or (
            int(self.current_clip_start_time) >= int(self.end_unix_time)
        )
