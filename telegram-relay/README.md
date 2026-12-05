# Telegram relay for the ERP

This relay runs as a separate process on the England VPS. It accepts Telegram webhooks for one approved group and queues new text, captions, photos, PDFs, image files and message edits in SQLite. The ERP syncs the queue over authenticated HTTPS. Attachments are downloaded via the relay when requested. The existing Binance candle job has its own process.

## 1. Create the bot and get the group ID

1. In BotFather, create a company bot using `/newbot`. Save the token privately on the VPS.
2. If the company has approved automatic collection from the group, use `/setprivacy` in BotFather to disable Group Privacy Mode for this bot. Ask a group admin to add it. The ordinary group messages workflow does not require giving the bot admin rights.
3. Have a group member post a test message after adding the bot. The relay's `discover-chat` command below prints the IDs and names of groups seen in pending messages. Use the approved group's negative ID. Run this before registering a webhook for this bot.

[Telegram Group Privacy Mode](https://core.telegram.org/bots/features#privacy-mode)

## 2. Install the isolated service on the VPS

The example uses the existing Nginx on a Linux VPS with systemd and Python 3.10 or later. From the checked-out `telegram-relay` directory, run these on the England VPS.

```sh
python3 --version
sudo install -d -m 0755 /opt/candle-farmer/telegram-relay
sudo install -m 0644 relay.py /opt/candle-farmer/telegram-relay/relay.py
sudo install -m 0644 telegram-relay.service /etc/systemd/system/candle-telegram-relay.service
sudo install -m 0600 relay.env.example /etc/candle-telegram-relay.env
sudoedit /etc/candle-telegram-relay.env
```

Fill in the token and set `TELEGRAM_RELAY_PUBLIC_ORIGIN` to the CMS's current HTTPS origin, for example `https://cms.example.com`. Generate two different random values with `openssl rand -hex 32`, one for the Telegram webhook secret and one for the ERP read token. Once the bot is added and the group has a new message, discover the group ID.

```sh
sudo sh -c 'set -a; . /etc/candle-telegram-relay.env; python3 /opt/candle-farmer/telegram-relay/relay.py discover-chat'
```

Set `TELEGRAM_CHAT_ID` in the environment file. Keep the file private. Start the relay.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now candle-telegram-relay
sudo systemctl status candle-telegram-relay
```

## 3. Connect Telegram to the relay

Use the CMS's existing HTTPS hostname and certificate on the England VPS. Add the two locations from `nginx-location.conf` inside the CMS site's existing HTTPS `server { }` block, alongside its Spring Boot locations. Keep the CMS upstream and its existing routes as configured. The relay listens separately on loopback port 8788. If that port is already in use, choose a free port and set it in both the relay environment and the two Nginx locations.

If your Nginx configuration uses a snippets directory, copy `nginx-location.conf` there and add an `include` inside that HTTPS server block. Confirm your CMS homepage and the relay route both respond after the reload. An unauthenticated request to `https://cms.example.com/telegram-relay/v1/events` should return HTTP 401.

```sh
sudo nginx -t
sudo systemctl reload nginx
sudo sh -c 'set -a; . /etc/candle-telegram-relay.env; python3 /opt/candle-farmer/telegram-relay/relay.py register-webhook'
sudo sh -c 'set -a; . /etc/candle-telegram-relay.env; python3 /opt/candle-farmer/telegram-relay/relay.py status'
```

Once the webhook is registered, post a new photo and a PDF in the approved group. The webhook authenticates each delivery, stores it before acknowledging, and ignores protected messages and updates from other chats. Telegram delivers new updates to the service without relying on your phone. Earlier history is outside this live feed.

[Telegram webhook registration](https://core.telegram.org/bots/api#setwebhook)

## 4. Verify the connection from the ERP server

Run this from the machine that hosts the ERP. Use the CMS hostname and the ERP relay read token. A JSON response containing the test message confirms the server-to-server route. An empty event list with HTTP 200 confirms access and means there's no queued item after that cursor.

```sh
read -rsp 'Relay read token: ' RELAY_READ_TOKEN
printf '\n'
curl --fail --show-error --silent \
  -H "Authorization: Bearer $RELAY_READ_TOKEN" \
  'https://cms.example.com/telegram-relay/v1/events?after=0&limit=10'
unset RELAY_READ_TOKEN
```

The ERP integration should store `nextCursor` after saving each page, then request it as `after` on the next call. `hasMore` indicates another page. Use `chatId` and `messageId` to update an existing item when an edit arrives. The API includes `albumId` for grouping photos. The `photo.preview` and `photo.original` relative paths use the same read token and should be fetched by the ERP server. PDFs and images sent as documents use `document.download` when available. The object includes the original display name, MIME type, declared size, and a `downloadable` flag. Keep thumbnails and file downloads behind the ERP's ROOT permission. Treat text, captions, and filenames as plain text in the ERP.

The hosted Telegram Bot API downloads files up to 20 MB. Known larger files appear in the feed with their metadata, but have no download link. [Telegram file downloads](https://core.telegram.org/bots/api#getfile)

## Updating an existing relay

After pulling the update on the VPS, restart the relay. It upgrades its SQLite queue in place.

```sh
sudo systemctl restart candle-telegram-relay
```

Use a new PDF to test the updated feed. Repost a specific PDF from before the update if you need it in the relay.

The ERP inbox and its ROOT access controls are a separate integration step. For this relay, the England VPS retains the SQLite queue across restarts. Review storage and retention with the company before enabling sustained collection. The feed serves only the configured group. Use a dedicated relay database for this integration.

## Local test

```sh
python3 -B -m unittest -v test_relay
```
