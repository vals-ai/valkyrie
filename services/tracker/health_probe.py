from http.client import HTTPConnection
import sys


if __name__ == "__main__":
    connection = HTTPConnection("127.0.0.1", int(sys.argv[1]), timeout=5)
    try:
        connection.request("GET", "/health")
        sys.exit(not 200 <= connection.getresponse().status < 300)
    finally:
        connection.close()
