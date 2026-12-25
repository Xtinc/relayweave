#ifndef RELAYWEAVE_PLATFORM_H
#define RELAYWEAVE_PLATFORM_H

// Use #if with these flags. Both are zero on other platforms.
#if defined(__linux__)
#define RELAYWEAVE_PLATFORM_LINUX 1
#else
#define RELAYWEAVE_PLATFORM_LINUX 0
#endif

#if defined(_WIN32)
#define RELAYWEAVE_PLATFORM_WINDOWS 1
#else
#define RELAYWEAVE_PLATFORM_WINDOWS 0
#endif

#endif
