"""Observe playback independently from blocking website requests."""
import os
import sqlite3
import sys
import time
from queue import Empty, Queue
from threading import Thread

import xbmc
import xbmcgui

sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'resources', 'site-packages'))
from seasonvar import discovery, metadata, progress
from seasonvar.requester import Requester, ServiceError


def fetch_one(client):
    with metadata.database() as db:
        row = db.execute('SELECT path FROM shows WHERE queued > ? '
                         'ORDER BY queued DESC, rowid LIMIT 1',
                         (int(time.time()) - 3600,)).fetchone()
    if not row:
        return 5
    path = row[0]
    try:
        page = client.request('Metadata', path)
        metadata.store(path, metadata.extract(page))
        return 1
    except ServiceError:
        metadata.store(path, {})
        return 30


def network(queue):
    client = Requester(public=True)
    delay = 1
    scan = None
    while True:
        try:
            item = queue.get(timeout=delay)
        except Empty:
            try:
                scan = discovery.step(scan)
                delay = 1 if scan is not None else fetch_one(client)
            except (ServiceError, sqlite3.Error, OSError, ValueError, RuntimeError,
                    TypeError, KeyError) as exc:
                xbmc.log('[Seasonvar] Background check failed: ' + type(exc).__name__,
                         xbmc.LOGWARNING)
                scan = None
                delay = 5
            continue
        if item is None:
            return
        try:
            progress.sync(item)
        except (ServiceError, OSError, ValueError, TypeError, KeyError) as exc:
            xbmc.log('[Seasonvar] Episode sync failed: ' + type(exc).__name__, xbmc.LOGWARNING)
            xbmcgui.Dialog().notification('Seasonvar', 'Progress saved locally. Website update failed.')


def run():
    monitor = xbmc.Monitor()
    jobs = Queue()
    worker = Thread(target=network, args=(jobs,), name='SeasonvarNetwork')
    tracker = progress.Tracker()
    tracker.submit = jobs.put
    worker.start()
    try:
        while not monitor.waitForAbort(1):
            tracker.sample()
    finally:
        tracker.finish()
        jobs.put(None)
        worker.join()


if __name__ == '__main__':
    run()
