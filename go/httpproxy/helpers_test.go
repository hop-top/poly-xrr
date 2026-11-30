package httpproxy_test

import (
	xrr "hop.top/xrr"
	xhttp "hop.top/xrr/adapters/http"
)

type xhttpReq = xhttp.Request

func xrrFingerprint(r *xhttp.Request) (string, error) {
	var req xrr.Request = r
	return xhttp.NewAdapter().Fingerprint(req)
}
