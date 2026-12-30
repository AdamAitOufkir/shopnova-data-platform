"""Local HTTP server settings, deliberately bounded even during development."""
bind = "0.0.0.0:8000"
workers = 2
threads = 2
accesslog = "-"
errorlog = "-"
# Browsers share localhost cookies across ports. Allow a larger Cookie field
# than Gunicorn's 8,190-byte default, without accepting unbounded headers.
limit_request_field_size = 32768
