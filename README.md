# lolka.js

**Fork of [discord.js](https://github.com/discordjs/discord.js) (stable release 14.26.4), licensed under Apache-2.0.**
Copyright (c) the discord.js contributors.

`lolka.js` is a Node.js module for interacting with the **lolka** bot API. It targets lolka by
default (REST/Gateway, no manual overrides needed), decodes lolka snowflakes, and resolves lolka
CDN asset URLs. See [`NOTICE`](https://github.com/Lolka-App/lolka.js/blob/main/NOTICE) /
[`LICENSE`](https://github.com/Lolka-App/lolka.js/blob/main/LICENSE) for licensing.

## Installing

```sh
npm install lolka.js
```

**Node.js 18.20 or newer is required.**

## Quick Example

```js
const { Client, GatewayIntentBits } = require('lolka.js');

const client = new Client({ intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages] });

client.once('ready', () => {
	console.log(`Logged on as ${client.user.tag}`);
});

client.on('messageCreate', (message) => {
	if (message.author.bot) return;
	if (message.content === 'ping') message.channel.send('pong');
});

client.login('token');
```

## Voice

Voice works over WebRTC (lolka's voice stack, not Discord's UDP transport) and ships with the base
install. The transport is [node-datachannel](https://github.com/murat-dogan/node-datachannel) (libdatachannel):
it comes as a prebuilt binary for Linux (x64/arm64, glibc and musl), macOS (x64/arm64) and Windows
(x64/arm64), so nothing has to be compiled. There is no libwebrtc in your bot process.

Requirements:

- Node.js 18.20 or newer.
- **UDP access to the voice servers.** There is no ICE-TCP fallback: a bot in a network without outgoing
  UDP cannot join a voice channel.
- `ffmpeg` in the bot's environment to play anything other than Opus (see `inputType` below).

The API is in the spirit of `@discordjs/voice`: get a connection with `joinVoiceChannel`, play audio, and
(optionally) receive other participants' audio.

```js
const { Client, GatewayIntentBits, joinVoiceChannel } = require('lolka.js');

const client = new Client({
	intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildVoiceStates, GatewayIntentBits.GuildMessages],
});

client.on('messageCreate', async (message) => {
	if (message.content !== '!play') return;

	const channel = message.member?.voice?.channel;
	if (!channel) return message.reply('Join a voice channel first.');

	const connection = joinVoiceChannel({
		channelId: channel.id,
		guildId: channel.guild.id,
		adapterCreator: channel.guild.voiceAdapterCreator,
	});

	await connection.awaitReady();
	connection.play('song.mp3'); // a file path or any Readable stream (encoded to Opus by ffmpeg)

	connection.on('idle', () => console.log('playback finished'));
});

client.login('token');
```

Leave the channel with `connection.destroy()`, and stop playback (without leaving) with
`connection.stop()`. `connection.pause()` / `connection.resume()` (alias `unpause()`) pause and continue
playback. When the sound stops (pause, `stop()`, end of the source, switching to the next track) the bot sends
five short silence packets so the listener's decoder fades out smoothly, and then nothing at all: while paused,
idle, or during longer silence inside a stream there are no packets and the speaking indicator goes out. `connection.paused` tells whether playback is paused.

### Playing audio

`connection.play(input, { inputType, bitrate })`:

| option | description |
| --- | --- |
| `inputType` | `'arbitrary'` (default): a path or a Readable in any format, encoded by ffmpeg to stereo Opus (20 ms frames, `bitrate` kbit/s, FEC) and streamed. `'ogg/opus'` / `'webm/opus'`: a path or a Readable with Ogg/Opus or WebM/Opus, sent **without ffmpeg and without re-encoding**. `'opus'`: an object-mode Readable of ready Opus packets |
| `bitrate` | Encoder bitrate in kbit/s for `'arbitrary'`, default `128` |

Opus packets are never decoded or re-encoded by the library. Packets that carry several 20 ms frames are split
into single 20 ms packets; other durations (10 ms, 40 ms and 60 ms SILK) are sent as they are and paced by their
real length – listeners play them fine, but the speaking indicator may not light up for those. Starting a new
`play()` stops the previous one.

The library keeps counters of what it sent: `connection.stats()` returns `packetsSent`, `bytesSent`, `underruns`,
`lateTicks`, `bursts`, `resyncs`, `silentSkipped`, `drops`, plus `playing`, `paused`, `queuedFrames`,
`transportState`, `receiving` and `consumers`. All connections of a process share one 20 ms pacer; if your
code blocks the event loop for long, expect `lateTicks`/`bursts` to grow and audio to stutter on the listener side.

ffmpeg is started with a lowered priority so it does not get in the way of sending. Plan for roughly one CPU core
per 50 voice channels when you re-encode (even more under a hard CPU limit such as a container or Kubernetes limit);
ready Opus (`'ogg/opus'`, `'webm/opus'`, `'opus'`) hardly loads the CPU.

### Receiving audio

Receiving is off until you ask for it: the bot does not create a receive transport and does not consume anybody's
audio. Any of these turns it on (it then stays on until the connection moves to another voice server or is destroyed; the voice server has no way
to close a consumer, so the library only stops listening to participants who left):

- `joinVoiceChannel({ ..., receive: true })`;
- adding a `'track'` listener;
- calling `connection.receiver.subscribe(userId)`.

```js
// Opus packets of one participant as an object-mode Readable (one Buffer = one Opus packet)
const opus = connection.receiver.subscribe(userId);
opus.on('data', (packet) => decoder.write(packet)); // decode with prism.opus.Decoder, @discordjs/opus or opusscript

// or one event per participant track
connection.on('track', (track, userId, producerId) => {
	track.on('packet', (opus, { sequence, timestamp, ssrc }) => {});
	track.on('ended', () => {});
	// track.createReadStream() gives the same packets as a stream, track.stop() stops receiving this track
});
```

The stream returned by `subscribe(userId)` ends when that participant's audio producer closes or the connection is
destroyed; it survives moves to another voice server. Participants who are already in the channel when receiving
is turned on are delivered right away. The library does not decode Opus; PCM is up to you. `stream.dropped` counts packets dropped because you read too slowly.

Participants that leave are closed in the receive session (`m=audio 0`), but the native media section behind each
of them stays in libdatachannel (about 40 KB each), so a long-running receiver would grow. Memory is bounded by
rebuilding instead: when more than `VoiceConnection.recvRebuildThreshold` (128 by default) participants have left,
the library opens a new receive transport, consumes the active participants again and switches to it. Tracks and
`subscribe()` streams keep working; at most a short gap in audio is possible while this happens. The old transport is
then closed on the voice server with the `closeTransport` signaling call so it stops sending media to a closed
socket; a voice server that does not know this method answers with an error, which is only written to the
`NODE_DEBUG=lolkajs-voice` log and never emitted as `'error'`. Consumers of participants who left are not closed
individually on the server; they go away with their transport or with the session.

### Process-wide state

node-datachannel keeps global native threads. When the last voice connection of the process closes, lolka.js
calls node-datachannel's global `cleanup()` so the process can exit; if your bot uses node-datachannel on its
own, do not rely on peer connections staying alive after the last lolka voice connection is gone.

### Moves and reconnects

Calling `joinVoiceChannel` again for a guild that already has a live connection reuses it and moves the
bot via `connection.rejoin({ channelId, selfMute, selfDeaf })` (all fields optional), like `@discordjs/voice`.
Moving the bot between channels, or the channel being moved to another voice server, is transparent to
`play()`: the player is kept and playback continues on the new session. After such a move the `'track'` event fires
again for every participant (the old tracks end), and `ready` is still emitted only once. If the voice
server kicks the bot, or the connection to the voice server is lost, and no move follows within a few
seconds, the connection is destroyed (`state` stays `'ready'` during that grace period). A failed initial
start also destroys the connection, so the next `joinVoiceChannel` creates a fresh one. Connections are
reused per client and guild, so several clients in one process do not interfere.

`joinVoiceChannel(options)` accepts:

| option | type | description |
| --- | --- | --- |
| `channelId` | `string` | Voice channel id |
| `guildId` | `string` | Guild id |
| `adapterCreator` | `Function` | `guild.voiceAdapterCreator` |
| `selfMute` | `boolean` | default `false` |
| `selfDeaf` | `boolean` | default `false` |
| `receive` | `boolean` | turn receiving on right away, default `false` |

Besides the events above, the connection emits `'speaking'` `(userId, speaking)` when the voice server reports that
a participant started or stopped talking.

### Migrating from 0.4

0.5.0 replaces `@roamhq/wrtc` and `mediasoup-client` with node-datachannel. What changes for you:

- **`'track'` hands out a different object.** It used to be a wrtc `MediaStreamTrack`; it is now a `RemoteAudioTrack`
  (an `EventEmitter`) with `userId`, `producerId`, `readyState`, the events `'packet'` `(opus, { sequence, timestamp, ssrc })`
  and `'ended'`, and the methods `createReadStream()` and `stop()`. Code such as `new RTCAudioSink(track)` no longer works.
  To get PCM, decode the Opus packets yourself (`prism.opus.Decoder` with `@discordjs/opus` or `opusscript`; neither is a
  dependency of lolka.js). `connection.receiver.subscribe(userId)` is the stream-shaped alternative.
- **Listening to `'track'` turns receiving on.** Before, receiving was always on; now a bot that never asks for it does not
  receive or decode anything.
- **UDP is required** to reach the voice servers; the ICE-TCP fallback is gone.
- **Node.js 18.20 or newer.**
- `play()` accepts a second argument (`inputType`, `bitrate`); audio is now encoded to Opus once by ffmpeg (or sent as is for
  Opus inputs) instead of being fed to libwebrtc as PCM. After a short silence tail (five packets) the bot sends nothing while paused, idle and in silence.
- New: `pause()`, `resume()`, `unpause()`, `paused`, `receiver`, `stats()`, `joinVoiceChannel({ receive })`, the `'speaking'` event.
- Everything else (`joinVoiceChannel`, `awaitReady`, `rejoin`, `stop`, `destroy`, `kickGraceMs` and the
  `ready` / `playing` / `idle` / `destroyed` / `error` events) is unchanged.

## Configuration

`lolka.js` talks to the public lolka by default. These environment variables override the endpoints
(read when a client is created, no trailing slash needed):

| variable | default | description |
| --- | --- | --- |
| `LOLKA_API_BASE` | `https://lolka.app/api/bot` | Bot API base (the library appends `/v10`). The gateway URL is taken from `GET /gateway/bot` |
| `LOLKA_CDN` | `https://cdn.lolka.app` | CDN for avatars, banners, icons, emojis, soundboard |
| `LOLKA_WEB` | `https://lolka.app` | Web client, used for channel/message links and bot authorization |
| `LOLKA_INVITE` | `https://lolka.gg` | Base of invite links |

### CDN

The lolka CDN does no resizing and serves only webp, so the `size`, `extension` and `forceStatic`
options of `avatarURL()`, `iconURL()`, `bannerURL()` and friends are ignored. `client.rest.cdn` is a
`LolkaCDN` (exported, together with the `LolkaCDNBase`, `LolkaWebBase`, `LolkaInviteBase` and
`LolkaApiBase` constants, which are snapshots of the values at load time).

### Links

- `invite.url` is `https://lolka.gg/{code}`; invites are also recognised as `https://lolka.app/i/{code}`
- `client.generateInvite()` returns `https://lolka.app/bot-authorize?client_id=...`
- `webhook.url` is `https://lolka.app/api/webhooks/{id}/{token}`; `WebhookClient` accepts such URLs
- `channel.url` is `https://lolka.app/servers/{guild}/channels/{channel}` (DMs: `/me/channels/{channel}`),
  `message.url` appends `/{message}`
- the exported `channelLink()` and `messageLink()` build the same URLs
