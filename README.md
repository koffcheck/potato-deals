# Potato Deals 🥔

**English** · [Русский](README.ru.md)

![Potato Deals](assets/banner.jpg)

**Your Steam wishlist prices, right in Game Mode on Steam Deck.**

Potato Deals is a [Decky Loader](https://decky.xyz/) plugin. It shows the games on your Steam wishlist with their current prices and discounts in the Quick Access menu, so you can check what's on sale without opening a browser or the store.

## Download 📥

**[⬇️ Download Potato Deals v3.2.1](https://github.com/koffcheck/potato-deals/releases/download/v3.2.1/potato-deals-v3.2.1.zip)** · [All releases](https://github.com/koffcheck/potato-deals/releases)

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
- Metacritic score and release date. Unreleased games are marked.
- Sort by biggest discount, lowest or highest price, title, wishlist order or Metacritic score.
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
- **Prices**: taken from the Steam store for the region you selected. All games are priced in a few batched requests. Covers and ratings are loaded once and then reused.
- **Currency conversion**: done with exchange rates (refreshed every few hours) from [open.er-api.com](https://www.exchangerate-api.com/). If rates are unavailable, prices are shown in the store's own currency.
- **Privacy**: all data stays on your Steam Deck in the plugin's data folder. The plugin needs no root access and sends nothing anywhere except requests to Steam, the exchange-rate service and CheapShark (for Metacritic scores).

## Troubleshooting 🛟

| Problem | What to do |
|---|---|
| "List is empty or private" | Make your game details public (see First Start), then press Refresh List again. |
| Some games have no price | The game is not sold in your selected region, is free, is delisted, or isn't released yet. You can check it in the Steam store for that region. |
| Prices are missing right after changing region | Wait for the refresh to finish. The first refresh in a new region takes longer. |
| "Rate limit" message | Steam is limiting requests for a short while. Wait a few minutes and refresh again. |
| The panel says the plugin failed to start | Reinstall the latest ZIP. If it keeps happening, open an issue and include the message shown. |

## What's New in 3.2.1 🆕

- Prices are now loaded in batches. Large wishlists and region changes (for example to Uzbekistan) no longer leave most games without a price.
- Pinned games stay pinned after you switch the store region.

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
