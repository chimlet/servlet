"""Apply limits only to an owned lab child, then replace this wrapper."""
import os
import resource
import sys

limit = int(sys.argv[1])
resource.setrlimit(resource.RLIMIT_NOFILE, (limit, limit))
os.execvpe(sys.argv[2], sys.argv[2:], os.environ)
