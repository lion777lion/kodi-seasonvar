"""One worker per Kodi profile. No playback or account data in the queue."""
import os
import sqlite3
import sys
import time

import xbmc

sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'resources', 'site-packages'))
from seasonvar import metadata
from seasonvar.requester import Requester, ServiceError


def run():
    monitor = xbmc.Monitor()
    client = Requester(public=True)
    delay = 1
    while not monitor.waitForAbort(delay):
        delay = 5
        try:
            with metadata.database() as db:
                row = db.execute('SELECT path FROM shows WHERE queued > ? '
                                 'ORDER BY queued DESC, rowid LIMIT 1',
                                 (int(time.time()) - 3600,)).fetchone()
                if not row:
                    continue
            path = row[0]
            try:
                page = client.request('Metadata', path)
                metadata.store(path, metadata.extract(page))
                delay = 1
            except ServiceError:
                metadata.store(path, {})
                delay = 30
        except (sqlite3.Error, OSError):
            delay = 15


if __name__ == '__main__':
    run()
