import argparse
from app.config import get_settings
from app.db import get_connection, immediate_tx, init_db, init_replay_db


def main() -> None:
    parser = argparse.ArgumentParser(description="Inisialisasi atau reset data demo Aplikasi A")
    parser.add_argument("--reset", action="store_true", help="Hapus data transaksi/read model demo Aplikasi A")
    args = parser.parse_args()

    settings = get_settings()
    init_db(settings.app_a_db_path)
    init_replay_db(settings.app_a_replay_db_path)

    if args.reset:
        for path, tables in (
            (settings.app_a_db_path, ("inbox_events", "outbox_commands", "reservation_timeline", "reservations")),
            (settings.app_a_replay_db_path, ("replay_timeline", "replay_read_model", "replay_runs")),
        ):
            conn = get_connection(path)
            try:
                with immediate_tx(conn):
                    for tbl in tables:
                        conn.execute(f"DELETE FROM {tbl}")
            finally:
                conn.close()
        print("Reset data demo Aplikasi A selesai.")
    else:
        print("Inisialisasi Aplikasi A selesai.")


if __name__ == "__main__":
    main()
