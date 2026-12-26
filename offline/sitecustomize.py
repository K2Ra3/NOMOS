"""Local-only network policy for the offline Python test process and its children."""
import ipaddress
import socket
import sys

def local(host):
    if host is None or host in ("localhost", b"localhost"):
        return True
    if isinstance(host, bytes):
        host = host.decode("ascii")
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False

def audit(event, args):
    if event in ("socket.connect", "socket.sendto", "socket.bind"):
        if args[0].family in (socket.AF_INET,socket.AF_INET6) and not local(args[1][0]):
            raise PermissionError("NOMOS offline tests allow loopback only")
    if event in ("socket.getaddrinfo","socket.gethostbyname","socket.gethostbyaddr") and not local(args[0]):
        raise PermissionError("NOMOS offline tests forbid external lookup")

sys.addaudithook(audit)
