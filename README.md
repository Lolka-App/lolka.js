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
install. Voice is built in: the package carries its own binaries for seven platforms, so nothing is downloaded or
compiled at install time (the package has no install scripts and works with `npm install --ignore-scripts` and
offline): Linux x64/arm64 (glibc 2.28+ and musl), macOS x64/arm64 and Windows x64.

On any other platform (for example Windows arm64 or FreeBSD) `require('lolka.js')` and everything except voice
work as usual, and voice fails with an error whose `code` is `LOLKA_VOICE_UNSUPPORTED` and whose message lists the
supported platforms.

Requirements:

- Node.js 18.20 or newer, macOS 11 or newer on a Mac.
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
| `inputType` | `'arbitrary'` (default): a path or a Readable in any format, encoded by ffmpeg to stereo Opus (20 ms frames, `bitrate` kbit/s, FEC) and streamed. `'raw'`: a Readable with headerless s16le PCM (48 kHz, stereo), encoded by ffmpeg. `'ogg/opus'` / `'webm/opus'`: a path or a Readable with Ogg/Opus or WebM/Opus, sent **without ffmpeg and without re-encoding**. `'opus'`: an object-mode Readable of ready Opus packets |
| `bitrate` | Encoder bitrate in kbit/s for `'arbitrary'` and `'raw'`, default `128` |

Opus packets are never decoded or re-encoded by the library. Packets that carry several 20 ms frames are split
into single 20 ms packets; other durations (10 ms, 40 ms and 60 ms SILK) are sent as they are and paced by their
real length – listeners play them fine, but the speaking indicator may not light up for those. Starting a new
`play()` stops the previous one.

The library keeps counters of what it sent: `connection.stats()` returns `packetsSent`, `bytesSent`, `underruns`,
`lateTicks`, `bursts`, `resyncs`, `silentSkipped`, `drops`, `skipped`, plus `playing`, `paused`, `subscribed`, `queuedFrames`,
`transportState`, `receiving` and `consumers`. Pacing runs in a thread shared by all connections of the
process, so a blocked event loop does not break sound that is already queued: a block shorter than about a second
makes no gap for the listener (what is queued is sent on time; the source is refilled when the loop is free again).
`lateTicks` and `bursts` describe that native pacer.

ffmpeg is started with a lowered priority so it does not get in the way of sending. Plan for roughly one CPU core
per 50 voice channels when you re-encode (even more under a hard CPU limit such as a container or Kubernetes limit);
ready Opus (`'ogg/opus'`, `'webm/opus'`, `'opus'`) hardly loads the CPU.

### Playing one track in many channels

Radio and music bots often play the same thing in many channels at once. Calling `connection.play()` in every
channel reads and encodes the sound once per channel – with a hundred channels that is several CPU cores spent on
ffmpeg alone. A **player** reads and encodes the sound once and plays it into every channel that is subscribed to it.

The API is the one from `@discordjs/voice`: `createAudioPlayer`, `createAudioResource`, `connection.subscribe(player)`.

```js
const {
	joinVoiceChannel,
	createAudioPlayer,
	createAudioResource,
	AudioPlayerStatus,
	NoSubscriberBehavior,
} = require('lolka.js');

// For live radio keep playing when nobody listens and tolerate short network hiccups
const player = createAudioPlayer({
	behaviors: { noSubscriber: NoSubscriberBehavior.Play, maxMissedFrames: 250 },
});
player.on('error', (error) => console.error(error.message, error.resource.metadata));
player.on(AudioPlayerStatus.Idle, () => player.play(createAudioResource(nextTrack(), { metadata: { title: 'next' } })));
player.play(createAudioResource('radio.mp3', { metadata: { title: 'radio' } }));

// every channel the bot joins hears the same track
async function joinAndListen(channel) {
	const connection = joinVoiceChannel({
		channelId: channel.id,
		guildId: channel.guild.id,
		adapterCreator: channel.guild.voiceAdapterCreator,
	});
	await connection.awaitReady();
	return connection.subscribe(player); // PlayerSubscription
}

const subscriptions = new Map();
client.on('messageCreate', async (message) => {
	const channel = message.member?.voice?.channel;
	if (!channel) return;
	if (message.content === '!radio') subscriptions.set(channel.id, await joinAndListen(channel));
	// only this channel goes quiet, the others keep playing
	if (message.content === '!quiet') subscriptions.get(channel.id)?.unsubscribe();
});
```

- **One source, many channels.** `player.play()`, `pause()`, `unpause()` and `stop()` act on all subscribed channels at
  once. When a track ends the player goes `idle`, the channels stay subscribed, and the next `player.play()` sounds in all
  of them.
- **Joining late.** A channel that subscribes in the middle of a track plays it from the place the player is at now.
- **Per-channel control.** `subscription.unsubscribe()` (or `connection.stop()`, `connection.destroy()`) removes only that
  channel. `connection.pause()` / `connection.resume()` pause only that channel; after `resume()` it plays from the place
  the player is at now, what it missed is not replayed. A connection has one subscription at a time: `connection.subscribe()`
  with another player replaces the old subscription, and with the same player returns the existing one. It returns
  `undefined` once the connection is destroyed.
- **Moving.** A subscription survives a move of the channel to another voice server.
- **Nobody is listening.** With the default `NoSubscriberBehavior.Pause` the player pauses itself when no channel can receive
  sound (all are paused, not connected yet, or there are none) and continues when one can: a file does not move on while
  nobody listens, and ffmpeg stands still. `NoSubscriberBehavior.Play` keeps the clock and the source running, so a channel
  that joins hears the live broadcast – use it for radio. `NoSubscriberBehavior.Stop` stops the player on the first moment
  without a channel that can receive, exactly as in `@discordjs/voice`.
- **Live streams.** `maxMissedFrames` (default 5, as in `@discordjs/voice`) is how many frames in a row the source may be
  late before the player stops. A live stream over a flaky network needs a larger value, otherwise the first short hiccup
  stops the player.
- **A slow channel does not slow the others.** A channel that cannot keep up skips ahead to the current place;
  `connection.stats().skipped` counts the skipped frames.
- **One process.** A player lives inside one process. If the bot runs in several processes (shards), create a player in
  each: the sound is then encoded once per process, not once per channel.

`player.stats()` returns `status`, `subscribers`, `activeSubscribers`, `queuedFrames`, `framesPublished`, `underruns` and
`resyncs`.

`connection.play(input)` still works as before and is the short way to play into one channel. It removes the connection's
subscription. `connection.subscribe(player)` stops the connection's own playback (without an `'idle'` event). The
connection's `'playing'` and `'idle'` events belong to `connection.play()` only; for a subscribed connection watch the
player's events. The subscription is `connection.subscription` (the connection's `state` is a string here, so it is not
`state.subscription` as in `@discordjs/voice`).

Code written for `@discordjs/voice` (player, resource, `subscribe`) works as it is, apart from `require('lolka.js')`, with
these differences:

- **No `inlineVolume`.** It throws a `TypeError`: the library does not process sound in your process. Change the volume
  in ffmpeg (for example `-af volume=0.5` when you start ffmpeg yourself). `StreamType.Raw` (headerless s16le PCM, 48 kHz,
  stereo) works: ffmpeg encodes it to Opus once for all channels. A prism-media `Decoder` or `VolumeTransformer` passed
  without `inputType` is treated as raw PCM. `resource.volume` and `resource.encoder` are always `undefined`.
- **A string is a path.** Without `inputType`, or with `'opus'` or `'raw'`, ffmpeg reads it (as in `@discordjs/voice`); with
  `'ogg/opus'` or `'webm/opus'` it is read without ffmpeg.
- **If ffmpeg dies** (a missing file, a broken stream, the process was killed) the player emits `'error'` with the reason
  and goes `idle`; it does not look like a normal end of the track.
- **A missed frame is a gap, not a frame of silence.** When the source is late the channel simply sends nothing for that
  moment. `maxMissedFrames` counts them as in `@discordjs/voice`.
- **The silence tail is always five packets and belongs to each channel.** `player.pause(interpolateSilence)`,
  `player.stop(force)` and `silencePaddingFrames` are accepted for compatibility; `stop()` always goes to `idle` at once.
- **Extensions:** `createAudioResource(input, { bitrate })` for `'arbitrary'` and `'raw'`, `player.stats()`, `connection.pause()` /
  `connection.resume()` for a subscribed connection.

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

Memory stays bounded however long a receiver runs: when more than `VoiceConnection.recvRebuildThreshold` (128 by default)
participants have left, the library opens a new receive transport, consumes the active participants again and switches to it.
Tracks and `subscribe()` streams keep working; at most a short gap in audio is possible while this happens. The old transport
is then closed on the voice server with the `closeTransport` signaling call; a voice server that does not know this method
answers with an error, which is only written to the `NODE_DEBUG=lolkajs-voice` log and never emitted as `'error'`.

### Process-wide state

Voice starts lazily, with the first voice connection or player; before that a bot has no voice threads.
The number of threads does not depend on the number of channels. The process exits on its own when the last connection is closed and nothing is playing: the
voice holds the event loop only while a peer is open or a source is playing, so there is no global `cleanup()` to call.
Voice works inside `worker_threads` (for example `ShardingManager` with `mode: 'worker'`).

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

0.5.3 (0.5.0 and 0.5.1 were never published to npm; 0.5.2 was the first 0.5 release) replaces `@roamhq/wrtc` with built-in voice. What changes for you:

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
  Opus inputs) instead of being fed as PCM. After a short silence tail (five packets) the bot sends nothing while paused, idle and in silence.
- New: `pause()`, `resume()`, `unpause()`, `paused`, `receiver`, `stats()`, `joinVoiceChannel({ receive })`, the `'speaking'` event.
- New: `createAudioPlayer`, `createAudioResource` and `connection.subscribe(player)` – one track in many channels, read and encoded once (see "Playing one track in many channels").
- If ffmpeg cannot read the input (a missing file, a broken stream), `play()` reports `'error'` (when there is a listener) and `'idle'`.
- Everything else (`joinVoiceChannel`, `awaitReady`, `rejoin`, `stop`, `destroy`, `kickGraceMs` and the
  `ready` / `playing` / `idle` / `destroyed` / `error` events) is unchanged.

### What does not map one to one

The public API of 0.5.2 and of `@discordjs/voice` is kept; these are the behaviours that differ because the work
moved into built-in voice:

- **Player events arrive asynchronously**, after the tick that caused them, not at the end of a JS timer tick.
  Their order is the same. A handler (for example one that starts ffmpeg on `idle`) no longer delays the packets of any
  channel.
- **Received packets arrive in batches** at most every 40 ms, so reception can be up to 40 ms later. The order inside a
  track holds. The `opus` buffer of a `'packet'` event is a slice of the shared batch buffer: copy it if you keep it.
- **A source error comes after the ready frames.** When ffmpeg or your Readable fails, the frames that were already
  queued are played out first and then `'error'` and `'idle'` follow, so the error can arrive up to about two seconds
  later than before.
- **`resource.started` counts packets, not 20 ms frames.** It becomes `true` after five Opus packets (or when the source
  has ended); a packet that carries several 20 ms frames counts once.
- **`connection.pause()` on an idle sender returns `true`** (it was `false` before).
- **An empty source** (a stream that ends without a single packet) goes `buffering` -> `idle` without `playing` and
  without an error.
- **No send errors from the pacer.** A failed send only increments `drops` and writes the first line to the
  `NODE_DEBUG=lolkajs-voice` log; there is no `'error'` for it.
- **Platforms are the seven listed above.** Windows arm64 is not supported.
- **Workers.** Voice works inside `worker_threads`; there is no `cleanup()` to call and the process exits by itself.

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
