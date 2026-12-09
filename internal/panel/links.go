package panel

// ai-generated: the whole file (panel).

import "github.com/openlibrecommunity/olcrtc/internal/link"

const (
	// linkVP8FPS and linkVP8Batch are the app's defaults: a link carries
	// the vp8 options only when they differ.
	linkVP8FPS   = 60
	linkVP8Batch = 64
)

// roomLink is the olcrtc:// link of client in room.
func (p *panel) roomLink(room Room, client Client) string {
	l := link.Link{
		Provider: room.Provider, Transport: room.Transport, Room: room.URL, Key: client.Key,
		Label: client.Name + " / " + room.Name, VP8FPS: linkVP8FPS, VP8Batch: linkVP8Batch,
	}
	if room.Transport == transportVP8 {
		l.VP8FPS, l.VP8Batch = p.opts.VP8FPS, p.opts.VP8Batch
	}
	return l.String()
}
