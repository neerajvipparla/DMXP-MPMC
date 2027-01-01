package capi

// Release builds will take the library for each platform from a separate module; see
// "How releases will work" in the README. Until then it comes from this checkout.

/*
#cgo LDFLAGS: ${SRCDIR}/../../../target/release/libdmxp_mpmc.a
#cgo linux LDFLAGS: -lgcc_s -lrt -lpthread -ldl -lm
*/
import "C"
