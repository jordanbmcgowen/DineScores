# MapDonut

A group of restaurants on the map: a ring split by the share of each grade, with the count in the middle.

- Segments run clockwise from the top in grade order: `grade-a`, `grade-b`, `grade-c`, `grade-f`, then `grade-unrated`. The center is `surface-raised`, the count `ink` in Inter bold, centered in the hole. `shadow-marker` under it.
- Four sizes by count: 40px across under 25 places, 48 under 100, 56 under 500, 64 from 500; never smaller than the pins around it.
- Counts over 1,000 read "1.2k", over 10,000 "15k". The spoken name gives every grade's count.
- Donuts that would touch merge into one.

Do: zoom in on tap; at street level a donut that remains is several places at one address, and a tap lists them.
Don't: label the segments, or use the donut for anything but grade mix.

Props: `counts` ({A, B, C, F, unrated}), `total`, `minRadius`.
