from greenback.__main__ import main
from greenback.service import Service
from greenback.wsgi import application, create_wsgi_app

app = application

__all__ = ["main", "app", "application", "Service", "create_wsgi_app"]


if __name__ == "__main__":
    main()
