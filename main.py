import asyncio
from bt import download
from mp4 import parse_header, parse_moov

async def main():
    await download("./bbb_sunflower_1080p_60fps_normal.mp4.torrent", 0, 10000, "header.bin")
    ftyp, moov = parse_header("header.bin")
    tracks = parse_moov(moov)

    start, end = 15, 200  # download the 15 ~ 200 seconds
    start_offset, end_offset = 9999999999999, 0
    for track in tracks:
        _start, _end = track.get_chunk_offset(start, end)
        start_offset = min(start_offset, _start)
        end_offset = max(end_offset, _end)
    
    print(start_offset, end_offset)
    save_file = f"sunflower_{start}_{end}.mp4"
    await download("./bbb_sunflower_1080p_60fps_normal.mp4.torrent", start_offset, end_offset, save_file)

    with open(save_file, "r+b") as f:
        f.seek(0)
        f.write(ftyp)
        f.seek(len(ftyp))
        f.write(moov)


if __name__ == "__main__":
    asyncio.run(main())
