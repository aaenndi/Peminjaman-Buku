import argparse
from app.config import get_settings
from app.db import get_connection, immediate_tx, init_db, seed_books


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed atau reset data sintetis Aplikasi B")
    parser.add_argument("--reset", action="store_true", help="Hapus transaksi demo lalu isi ulang 15 buku sintetis")
    args = parser.parse_args()

    settings = get_settings()
    init_db(settings.app_b_db_path)
    if args.reset:
        conn = get_connection(settings.app_b_db_path)
        try:
            with immediate_tx(conn):
                count = seed_books(conn, reset=True)
            print(f"Reset data Aplikasi B selesai: {count} buku sintetis tersedia.")
        finally:
            conn.close()
    else:
        print("Inisialisasi/seed Aplikasi B selesai.")


if __name__ == "__main__":
    main()
