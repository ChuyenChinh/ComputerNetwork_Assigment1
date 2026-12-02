#
# Copyright (C) 2026 pdnguyen of HCMC University of Technology VNU-HCM.
# All rights reserved.
# This file is part of the CO3093/CO3094 course,
# and is released under the LICENSE. Please see the LICENSE
# file that should have been included as part of this package.
#
# StreapRous release
#
# The authors hereby grant to Licensee personal permission to use
# and modify the Licensed Source Code for the sole purpose of studying
# while attending the course
#

"""
apps.chatapp
~~~~~~~~~~~~

A minimal group-chat web application built on the StreapRous router.

Every browser talks to the server with short HTTP requests that travel
over the team's raw-socket TCP stack (one TCP connection per request):

* ``POST /chat/send``      body ``{"user": "...", "text": "..."}``
* ``POST /chat/messages``  body ``{"since": <last id the browser has>}``

The server keeps the messages in memory. Browsers ask for new messages
every second or so (HTTP polling) because the server closes the TCP
connection after each response and cannot push data to the browser.
"""

import json
import threading
import time

from daemon import StreapRous

app = StreapRous()

#: Keep only the most recent messages so memory stays bounded.
MAX_MESSAGES = 200
#: Upper bounds for user input.
MAX_NAME_LEN = 20
MAX_TEXT_LEN = 500

#: In-memory chat history: list of {"id", "user", "text", "time"}.
messages = []
#: Id given to the next message (ids only grow, so "since" works).
next_id = 1
#: Each request runs in its own thread, so the shared list needs a lock.
messages_lock = threading.Lock()


def parse_json(body):
    """
    Decode a JSON request body.

    :param body (str): raw HTTP body.
    :rtype dict: decoded object, or None if the body is not a JSON object.
    """
    try:
        data = json.loads(body or "{}")
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


@app.route('/chat/send', methods=['POST'])
def send_message(headers=None, body=""):
    """
    Store one chat message.

    :param headers (dict): request headers (unused).
    :param body (str): JSON ``{"user": str, "text": str}``.
    :rtype dict: ``{"ok": True, "id": n}`` or ``{"ok": False, "error": ...}``.
    """
    global next_id

    data = parse_json(body)
    if data is None:
        return {"ok": False, "error": "body must be a JSON object"}

    user = str(data.get("user", "")).strip()[:MAX_NAME_LEN]
    text = str(data.get("text", "")).strip()[:MAX_TEXT_LEN]
    if not user or not text:
        return {"ok": False, "error": "user and text are required"}

    with messages_lock:
        message = {
            "id": next_id,
            "user": user,
            "text": text,
            "time": time.strftime("%H:%M:%S"),
        }
        next_id += 1
        messages.append(message)
        del messages[:-MAX_MESSAGES]      # drop the oldest ones

    print("[ChatApp] #{} {}: {}".format(message["id"], user, text))
    return {"ok": True, "id": message["id"]}


@app.route('/chat/messages', methods=['POST'])
def get_messages(headers=None, body=""):
    """
    Return the messages the browser has not seen yet.

    :param headers (dict): request headers (unused).
    :param body (str): JSON ``{"since": last_id}``; 0 means "everything".
    :rtype dict: ``{"messages": [...]}`` with ids greater than ``since``.
    """
    data = parse_json(body) or {}
    try:
        since = int(data.get("since", 0))
    except (TypeError, ValueError):
        since = 0

    with messages_lock:
        new_messages = [m for m in messages if m["id"] > since]
    return {"messages": new_messages}


def create_chatapp(ip, port, interface=None):
    """
    Start the backend with the chat routes.

    :param ip (str): server IP address (a real interface IP, not 127.x).
    :param port (int): server port.
    :param interface (str): network interface name (e.g. eth0).
    """
    from daemon.backend import create_backend
    create_backend(ip, port, app.routes, interface)
