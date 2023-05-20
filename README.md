# tcp-shadow-proxy

A TCP proxy that relays each client to a primary server and mirrors the client's
bytes to one or more shadow servers (staging, canary), so new server builds can be
tested against real traffic. Shadows never affect the client: their replies are
discarded, and a slow or dead shadow only loses its own copy.
