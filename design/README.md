# Design prototypes

Standalone HTML mockups. Not wired into the app — open them in a browser.

- `prototype.html` — full editor redesign: content-forward segment list,
  source above target, QA rail. Structure only; no Monaco, no schemas.
- `welcome-b.html` — welcome screen, typographic direction. This one is
  already ported into the app (`styles/13-welcome-screen.css`).

## Tools

- `preview.js` — screenshots the real UI in Chrome, without Tauri, on made-up data:

      node build.js && node design/preview.js glass editor out.png [width height]

- `ornament.js` — draws the embroidery in `ui/assets/` (`stitch.svg`, `rushnyk.svg`).

The current look is the `glass` theme: `styles/14-glass.css` + `src/07-glass.js`.
UI font: Fixel by MacPaw, SIL OFL 1.1 (`ui/assets/fonts/OFL.txt`).
