# Potato Deals 🥔

**English** · [Русский](README.ru.md)

![Potato Deals](assets/banner.jpg)

**Your Steam wishlist prices, right in Game Mode on Steam Deck.**

Potato Deals is a [Decky Loader](https://decky.xyz/) plugin. It shows the games on your Steam wishlist with their current prices and discounts in the Quick Access menu, so you can check what's on sale without opening a browser or the store.

## Download 📥

**[⬇️ Download Potato Deals v3.3.0](https://github.com/koffcheck/potato-deals/releases/download/v3.3.0/potato-deals-v3.3.0.zip)** · [All releases](https://github.com/koffcheck/potato-deals/releases)

> Download the file named `potato-deals-vX.Y.Z.zip`.
> `Source code (zip)` and `Source code (tar.gz)` are created automatically by GitHub. They are not the plugin and cannot be installed.

## Installation 🚀

You need [Decky Loader](https://decky.xyz/) installed on your Steam Deck.

1. Download `potato-deals-vX.Y.Z.zip` to your Steam Deck (in Desktop Mode, or copy it over from your computer).
2. In Game Mode, press `···` to open the Quick Access menu and go to **Decky**.
3. Open **Settings** (the gear icon), then **Developer**.
4. Choose **Install from ZIP** and select `potato-deals-vX.Y.Z.zip`.
5. Open **Potato Deals** from the Decky menu.

To update, install the newer ZIP the same way. Your settings and saved prices are kept.

## First Start 🎮

1. Open the **Settings** tab. Potato Deals tries to find your Steam ID automatically. If the field is empty, enter your SteamID64 (a 17-digit number, see [steamid.io](https://steamid.io/)).
2. Pick your **store region**, **currency** and **language**.
3. Go to the **Wishlist** tab and press **Refresh List**.

Your wishlist must be visible to the public: Steam → Profile → Edit Profile → Privacy Settings → **Game details: Public**. If it is private or friends-only, the plugin will tell you.

## Features ✨

**Wishlist tab**
- Every game on your wishlist, with its cover, current price, standard price and discount.
- Steam Deck compatibility: Verified, Playable or Unsupported.
- If a game has no price, the card says why: it is free, not released yet, not available in your region or not for sale.
- Metacritic score and release date. Unreleased games are marked.
- Sort by biggest discount, lowest or highest price, title, wishlist order or Metacritic score. Your choice is remembered.
- Prices older than 30 minutes refresh by themselves when you open the panel.
- Tap a game to open its Steam store page.
- The list is cached, so it opens instantly and also works offline.

**Sales tab**
- Current and upcoming Steam sale events, taken from Steam itself, with dates and progress.
- If Steam can't be reached, an approximate schedule of the big seasonal sales is shown.

**Settings tab**
- Store regions: US, EU, UK, Russia, Kazakhstan, Uzbekistan, Turkey, Argentina, Ukraine, Brazil, China and India. Prices are taken from that region's Steam store.
- Display currency: USD, EUR, RUB, KZT, UZS, TRY, UAH, BRL, CNY or GBP. Exchange rates are updated automatically.
- Interface languages: English, Русский, 简体中文.

## How It Works 🔧

- **Wishlist**: read from Steam's official wishlist service. No login or API key is needed for a public wishlist.
- **Prices**: taken from the Steam store for the region you selected. One request brings prices, titles, covers and Steam Deck compatibility for 100 games at once. If it is unavailable, the plugin falls back to the older, slower way.
- **Currency conversion**: done with exchange rates (refreshed every few hours) from [open.er-api.com](https://www.exchangerate-api.com/). If rates are unavailable, prices are shown in the store's own currency.
- **Privacy**: all data stays on your Steam Deck in the plugin's data folder. The plugin needs no root access and sends nothing anywhere except requests to Steam, the exchange-rate service and CheapShark (for Metacritic scores).

## Troubleshooting 🛟

| Problem | What to do |
|---|---|
| "List is empty or private" | Make your game details public (see First Start), then press Refresh List again. |
| A game has no price | The card says why. A dash means the price has not loaded yet: refresh the list. |
| Prices are missing right after changing region | Wait a few seconds for the refresh to finish. |
| "Rate limit" message | Steam is limiting requests for a short while. Wait a few minutes and refresh again. |
| The panel says the plugin failed to start | Reinstall the latest ZIP. If it keeps happening, open an issue and include the message shown. |

## What's New in 3.3.0 🆕

- Refreshing prices takes a few seconds instead of about a minute.
- Cards show Steam Deck compatibility and the reason when there is no price.
- Prices refresh by themselves when you open the panel, and the sort order is remembered.
- Game titles follow the plugin language, and new games have covers again.
- A temporary file read error can no longer erase your list and prices.
- Prices appear in your chosen currency right away, without updating exchange rates by hand.
- Changing the region while a refresh is running is no longer ignored.
- Pre-orders are no longer marked as released.

<details>
<summary>3.2.1</summary>

- Prices are now loaded in batches. Large wishlists and region changes (for example to Uzbekistan) no longer leave most games without a price.
- Pinned games stay pinned after you switch the store region.

</details>

<details>
<summary>3.2.0</summary>

- Wishlist sync uses Steam's official wishlist service. The old store endpoint no longer works reliably.
- An empty or private wishlist response no longer erases your saved games and prices.
- Pressing Refresh twice no longer starts two syncs at once.
- A choice of the US region is no longer overwritten by auto-detection.
- Discount badges stay visible when prices are shown in another currency.
- The data file is written safely and is readable only by you.
- If the backend can't start, the panel shows the reason instead of staying empty.

</details>

## Building From Source 🛠️

Requirements: Node.js 20+, Python 3.9+, `zip`.

```bash
npm ci
npm run typecheck
npm test
npm run build
npm run package   # builds release/potato-deals-vX.Y.Z.zip
```

The frontend is in `src/index.tsx` (React, `@decky/ui`). The Python backend is in `main.py` and `backend/`.

## Support 💬

Found a bug or have an idea? [Open an issue](https://github.com/koffcheck/potato-deals/issues). Please include the plugin version (shown at the bottom of the Settings tab), your store region, and what happened.

## License 📄

GPL-3.0. See [LICENSE](LICENSE).
