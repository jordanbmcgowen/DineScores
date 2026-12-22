# Button

A pill-shaped action. One primary per screen, at most.

- `variant="primary"`: an `ink` fill with `surface` text (dark by day, light at night; 16:1 and up). The one thing the screen is for: "Open the map", "Send".
- `variant="secondary"` (the default): `surface-raised` with `ink` text and a 1px `line` outline. Everything else: "Directions", "Share", "Alert".
- `variant="quiet"`: no fill until hovered. Low-stakes actions inside a panel: "Try again", "Cancel".
- Height `size-touch` (44px). `size="sm"` is `size-control` (36px), for pointer-only layouts from 768px; never on phones.
- `icon` puts one of the product's icons before the label; with no label it is a round icon button and needs `ariaLabel`.
- Labels are `label` (14px bold), sentence case, verb first, two words where possible.

Do: say what happens ("Request the report", not "Submit").
Don't: color a button with a grade color or with teal, put two primaries side by side, or disable a button without saying why nearby.

Props: `variant`, `size`, `icon`, `href` (renders a link), `disabled`, `ariaLabel`, `onClick`, `children`.
