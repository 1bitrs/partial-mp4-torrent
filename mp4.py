from typing import List
from pymp4.parser import Box
import struct



class Track:
    def __init__(self, 
    hdlr_type: bytes, 
    duration: int, 
    timescale: int, 
    sample_counts: List[int], 
    sample_deltas: List[int], 
    sync_samples: List[int],
    chunk_offsets: List[int],
    first_chunk: List[int],
    samples_per_chunk: List[int],
    ) -> None:
        self.hdlr_type = hdlr_type
        self.duration = duration
        self.timescale = timescale
        self.sample_counts = sample_counts
        self.sample_deltas = sample_deltas
        self.sync_samples = sync_samples
        self.chunk_offsets = chunk_offsets
        self.first_chunk = first_chunk
        self.samples_per_chunk = samples_per_chunk

    def __str__(self) -> str:
        return f"{self.hdlr_type}, {self.duration}, {self.timescale}, {self.sample_counts}, {self.sample_deltas}"

    def __repr__(self) -> str:
        return str(self)

    def get_chunk_offset(self, start: int, end: int):
        total_sample = sum(self.sample_counts)
        start_timescale = start * self.timescale
        end_timescale = end * self.timescale

        sample_index = 0
        sample_timescale = 0
        start_sample = total_sample
        end_sample  = 0
        for count, delta in zip(self.sample_counts, self.sample_deltas):
            for _ in range(count):
                sample_index += 1
                sample_timescale += delta
                if sample_timescale >= start_timescale and sample_timescale <= end_timescale:
                    start_sample = min(start_sample, sample_index)
                    end_sample = max(end_sample, sample_index)

        start_sync_sample = 0
        end_sync_sample = total_sample
        if self.sync_samples:
            for sync_sample in self.sync_samples:
                if sync_sample <= start_sample:
                    start_sync_sample = max(start_sync_sample, sync_sample)
                if sync_sample >= end_sample:
                    end_sync_sample = min(end_sync_sample, sync_sample)
        else:
            start_sync_sample = start_sample
            end_sync_sample = end_sample

        start_chunk, end_chunk = 0, len(self.chunk_offsets)+1
        j, p = 0, 0
        sample_index = 0
        for chunk_index in range(1, len(self.chunk_offsets)+1):
            if chunk_index == self.first_chunk[j]:
                p = self.samples_per_chunk[j]
                j += 1
            sample_index += p
            if sample_index <= start_sync_sample:
                start_chunk = max(start_chunk, chunk_index)
            if sample_index >= end_sync_sample:
                end_chunk = min(end_chunk, chunk_index)
        
        start_offset = self.chunk_offsets[start_chunk - 1]
        end_offset = self.chunk_offsets[end_chunk - 1]
        print(f"""
        track {self.hdlr_type}
        origin sample {start_sample} ~ {end_sample} 
        sync sample {start_sync_sample} ~ {end_sync_sample} 
        chunk {start_chunk} ~ {end_chunk}
        offset {start_offset} ~ {end_offset}
        """)
        return start_offset, end_offset


def parse_moov(moov: bytes) -> List[Track]:
    moov_box = Box.parse(moov)
    tracks = []
    for c1 in moov_box.children:
        hdlr_type = b""
        duration = 0
        timescale = 0
        sample_counts = []
        sample_deltas = []
        sync_samples = []
        chunk_offsets = []
        first_chunk = []
        samples_per_chunk = []
        if c1.type == b"trak":
            for c2 in c1.children:
                if c2.type == b"mdia":
                    for c3 in c2.children:
                        if c3.type == b"mdhd":
                            duration = c3.duration
                            timescale = c3.timescale
                        if c3.type == b"hdlr":
                            hdlr_type = c3.handler_type
                        if c3.type == b"minf":
                            for c4 in c3.children:
                                if c4.type == b"stbl":
                                    for c5 in c4.children:
                                        if c5.type == b"stts":
                                            sample_counts = [entry.sample_count for entry in c5.entries]
                                            sample_deltas = [entry.sample_delta for entry in c5.entries]
                                        if c5.type == b"stss":
                                            sync_samples = [entry.sample_number for entry in c5.entries]
                                        if c5.type == b"stsc":
                                            first_chunk = [entry.first_chunk for entry in c5.entries]
                                            samples_per_chunk = [entry.samples_per_chunk for entry in c5.entries]
                                        if c5.type == b"stco":
                                            chunk_offsets = [entry.chunk_offset for entry in c5.entries]
        if hdlr_type:
            track = Track(
                hdlr_type, 
                duration, 
                timescale, 
                sample_counts, 
                sample_deltas, 
                sync_samples, 
                chunk_offsets,
                first_chunk,
                samples_per_chunk,
            )
            tracks.append(track)
            print(track)
        
    return tracks


def parse_header(header_file: str):
    ftyp = b''
    moov = b''
    with open(header_file, "rb") as f:
        ftyp_len = struct.unpack(">I", f.read(4))[0]
        print(ftyp_len)
        f.seek(0)
        ftyp = f.read(ftyp_len)

        f.seek(ftyp_len)
        moov_len = struct.unpack(">I", f.read(4))[0]
        print(moov_len)
        f.seek(ftyp_len)
        moov = f.read(moov_len)

    return ftyp, moov