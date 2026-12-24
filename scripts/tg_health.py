"""Read JSON lines from tail -F. Counters cover the observed portion of the log."""
import argparse
import json
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job_id", type=int)
    args = parser.parse_args()
    retries = resets = 0
    warning = "-"
    for line in sys.stdin:
        try:
            row = json.loads(line)
        except ValueError:
            continue  # tail may start inside a record
        event = row["event"]
        if event == "telethon" and row.get("job_id") in (None, args.job_id):
            scope = "global" if row.get("job_id") is None else "job"
            warning = f"{scope} {row['timestamp']} {row['message']}"
            print(warning, flush=True)
        elif row.get("job_id") == args.job_id and "attempt" in row:
            retries += event in ("retry", "flood_wait")
            resets += event == "reset"
            print(f"{row['timestamp']} DC {row['dc_id']} msg {row['msg_id']} "
                  f"#{row['attempt']} {row['transfer_mode']} {event} "
                  f"fast senders={row['active_senders']} permits={row['active_permits']} standard={row['active_standard']} "
                  f"{row['bytes_downloaded']}/{row['expected_bytes']} B "
                  f"{row['bytes_per_s']/1048576:.2f} MiB/s retries={retries} resets={resets} "
                  f"{row.get('exception', '')} {row.get('message', '')} last warning={warning}", flush=True)


if __name__ == "__main__":
    main()
