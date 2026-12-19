package panel

// ai-generated: the whole file (panel).

import (
	"slices"

	"github.com/openlibrecommunity/olcrtc/internal/link"
)

const (
	// linkVP8FPS and linkVP8Batch are the app's defaults: a link carries
	// the vp8 options only when they differ.
	linkVP8FPS   = 60
	linkVP8Batch = 64
)

// roomLink is the olcrtc:// link of client in room. The room's own key is
// labelled with the room alone: there is no second name to tell.
//
// ai-generated: the label of a room's own key.
func (p *panel) roomLink(room Room, client Client) string {
	label := client.Name + " / " + room.Name
	if client.Room == room.ID {
		label = room.Name
	}
	l := link.Link{
		Provider: room.Provider, Transport: room.Transport, Room: room.URL, Key: client.Key,
		Label: label, VP8FPS: linkVP8FPS, VP8Batch: linkVP8Batch,
	}
	if room.Transport == transportVP8 {
		l.VP8FPS, l.VP8Batch = p.opts.VP8FPS, p.opts.VP8Batch
	}
	return l.String()
}

// roomOwner issues the key a room's own link is made under.
//
// ai-generated: the whole function.
func roomOwner(room Room) Client {
	return Client{ID: newID(8), Name: room.Name, Key: newID(32), Room: room.ID, Created: room.Created}
}

// ownerOf is the client holding room id's own key, or -1.
//
// ai-generated: the whole function.
func ownerOf(clients []Client, id string) int {
	return slices.IndexFunc(clients, func(c Client) bool { return c.Room == id })
}
