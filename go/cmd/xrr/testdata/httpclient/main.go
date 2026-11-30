// Command httpclient is a stand-in HTTP client that knows nothing about xrr.
//
//	httpclient [-env NAME] [-proxy] METHOD URL-or-PATH [BODY]
//
// With -env NAME the request goes to $NAME + PATH (a configurable base URL).
// With -proxy it honours HTTP_PROXY explicitly (Go skips proxies for loopback
// by default) and requests the absolute URL. Prints the status line, then the
// body. Exit 1 on a transport error.
package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

func main() {
	envName := flag.String("env", "", "env var holding the base URL")
	useProxy := flag.Bool("proxy", false, "go through $HTTP_PROXY")
	flag.Parse()
	a := flag.Args()
	if len(a) < 2 {
		fmt.Fprintln(os.Stderr, "usage: httpclient [-env NAME] [-proxy] METHOD URL [BODY]")
		os.Exit(2)
	}
	target := a[1]
	if *envName != "" {
		target = os.Getenv(*envName) + a[1]
	}
	body := ""
	if len(a) > 2 {
		body = a[2]
	}
	tr := &http.Transport{}
	if *useProxy {
		pu, err := url.Parse(os.Getenv("HTTP_PROXY"))
		if err != nil || pu.Host == "" {
			fmt.Fprintln(os.Stderr, "HTTP_PROXY not set")
			os.Exit(1)
		}
		tr.Proxy = http.ProxyURL(pu)
	}
	req, _ := http.NewRequest(a[0], target, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer client-secret-token-0123456789")
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	fmt.Printf("%d\n%s\n", resp.StatusCode, b)
}
