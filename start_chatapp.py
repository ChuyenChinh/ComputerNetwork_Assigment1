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
start_chatapp
~~~~~~~~~~~~~

Start the chat web application on the raw-socket TCP backend.

Usage (Linux, needs root for raw sockets)::

    sudo python3 start_chatapp.py 192.168.1.15 9000 eth0

Then open ``http://192.168.1.15:9000/chat.html`` from another machine.
"""

import sys

from apps.chatapp import create_chatapp
from start_backend import detect_interface, setup_rst_block

DEFAULT_PORT = 9000


def main(argv):
    """
    Parse ``IP [PORT] [INTERFACE]`` and start the chat backend.

    :param argv (list): command-line arguments without the program name.
    """
    if not argv:
        print("Usage: sudo python3 start_chatapp.py IP [PORT] [INTERFACE]")
        return 1

    ip = argv[0]
    port = int(argv[1]) if len(argv) > 1 else DEFAULT_PORT
    interface = argv[2] if len(argv) > 2 else detect_interface(ip)

    # The kernel does not know our raw-socket server, so it would answer
    # the client's packets with RST. Drop those RSTs first.
    setup_rst_block(ip, port)

    print("[ChatApp] Open http://{}:{}/chat.html in a browser".format(ip, port))
    create_chatapp(ip, port, interface)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
