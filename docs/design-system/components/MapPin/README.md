# MapPin

A restaurant on the map: a disc in its grade's color with its letter, a 2px `on-dark` ring and a soft shadow so it reads on any basemap.

- The letter is Bricolage Grotesque 800 at 0.625 of the disc, in the grade's ink, the same letter as on tiles and the card. It is measured where it is drawn and placed so it looks centered in the circle, on every device.
- The disc grows with zoom, from 22px across to 40px. It is never smaller than 22px, and its tap area is never smaller than 44px.
- The selected pin gets a `brand` halo 7px out.
- Where pins touch, the worse grade sits on top and keeps its letter: F, then C, B, A. The worse the grade, the more it must be seen.
- Names sit beside pins from zoom 10 in `caption` `ink` with a `surface` halo, only where they clear every pin.

Do: keep the letter on every pin.
Don't: animate pins. Nothing on the map pulses or breathes.

Props: `grade`, `radius` (11 to 20), `selected`.
