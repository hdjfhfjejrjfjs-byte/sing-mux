package mux

// hYamuxStreamWindow is how far a yamux stream's receive window may grow.
//
// yamux starts every stream with a window of 256 KB and, by default, never lets it grow: the
// sender stops each time 256 KB wait to be read, until a window update comes back. A download
// through one stream over loopback ran at 10.6 Gbit/s; with a window that may grow to 1 MB it
// runs at 12.4, at 7% less CPU. A window is what the receiver allows, so any yamux peer follows
// it. A stream whose reader stops can hold up to this much, so it stays at 1 MB: at 4 MB the
// same download ran at 13.4 Gbit/s, but its process took 23 MB more memory.
const hYamuxStreamWindow = 1 << 20
