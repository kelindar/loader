// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for details.

package http

import (
	"context"
	"io"
	stdhttp "net/http"
	"time"
)

const timeFormat = stdhttp.TimeFormat

// Client downloads files over HTTP. The zero value is ready to use.
type Client struct {
	http *stdhttp.Client
}

// New creates a new client for HTTP downloads.
func New() *Client {
	return &Client{
		http: &stdhttp.Client{},
	}
}

// DownloadIf downloads a file only if the updatedSince time is older than the resource
// timestamp itself.
func (c *Client) DownloadIf(ctx context.Context, uri string, updatedSince time.Time) ([]byte, error) {
	req, err := stdhttp.NewRequestWithContext(ctx, stdhttp.MethodHead, uri, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("If-Modified-Since", updatedSince.UTC().Format(timeFormat))
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	resp.Body.Close()

	// If we got a 304 status code, it's not modified
	if resp.StatusCode == stdhttp.StatusNotModified {
		return nil, nil
	}

	// Check for the 'Last-Modified' header
	if lastMod := resp.Header.Get("Last-Modified"); lastMod != "" {
		if updatedAt, err := time.Parse(timeFormat, lastMod); err == nil {
			if !isModified(updatedAt, updatedSince) {
				return nil, nil
			}
		}
	}

	return c.download(ctx, uri)
}

// Download simply downloads a file using an HTTP GET request.
func (c *Client) Download(uri string) ([]byte, error) {
	return c.download(context.Background(), uri)
}

// download performs an HTTP GET request and returns the response body.
func (c *Client) download(ctx context.Context, uri string) ([]byte, error) {
	req, err := stdhttp.NewRequestWithContext(ctx, stdhttp.MethodGet, uri, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	return io.ReadAll(resp.Body)
}

func (c *Client) httpClient() *stdhttp.Client {
	if c.http == nil {
		return stdhttp.DefaultClient
	}
	return c.http
}

func isModified(updatedAt, updatedSince time.Time) bool {
	return updatedAt.UTC().Unix() > updatedSince.UTC().Unix()
}
