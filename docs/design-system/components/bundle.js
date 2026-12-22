/* @ds-bundle: {"format":4,"namespace":"DineScores","components":[{"name":"BrandLockup"},{"name":"Button"},{"name":"Tag"},{"name":"GradeTile"},{"name":"FilterChip"},{"name":"RestaurantRow"},{"name":"CardHeader"},{"name":"Note"},{"name":"Panel"},{"name":"IssueTile"},{"name":"SeverityTag"},{"name":"FindingRow"},{"name":"VisitBars"},{"name":"MapPin"},{"name":"MapDonut"}]} */
/* DineScores components, written over window.React. Every color, size and
   radius comes from tokens.css (var(--token)); the classes are in bundle.css. */
(function () {
  var React = window.React;
  var h = React.createElement;

  var GRADE_LABELS = { A: 'Safe', B: 'Caution', C: 'Warning', F: 'Avoid' };
  var UNRATED_LABEL = 'Unrated';
  // Bricolage Grotesque 800: each letter moved so it looks centered, not
  // merely box-centered (an F's weight sits up and to the left).
  var NUDGE = { A: [0, -0.02], B: [0.007, -0.002], C: [-0.004, -0.004], F: [0.023, 0.04] };
  var DISPLAY_STACK = '"Bricolage Grotesque Variable", "Inter Variable", system-ui, sans-serif';
  var SANS_STACK = '"Inter Variable", Inter, system-ui, -apple-system, sans-serif';

  function cx() {
    var out = [];
    for (var i = 0; i < arguments.length; i++) if (arguments[i]) out.push(arguments[i]);
    return out.join(' ');
  }
  function tone(grade) { return GRADE_LABELS[grade] ? grade.toLowerCase() : 'unrated'; }
  function gradeLabel(grade) { return GRADE_LABELS[grade] || UNRATED_LABEL; }

  /* ---- Optical centering for text drawn in SVG (map pins, donut counts) ----
     Draws the text on a hidden canvas in the same font, reads where its ink
     landed, and answers where the text's origin must sit so the ink looks
     centered on a point. A letter takes a blend of its ink box and its center
     of mass (0.7; a C 0.2 sideways); a count takes its ink box alone. */
  var fontEpoch = 0;
  var inkCache = {};
  function inkOrigin(text, weight, size, stack, wx, wy) {
    var key = [text, weight, size, stack, wx, wy, fontEpoch].join('|');
    if (key in inkCache) return inkCache[key];
    var out = null;
    try {
      var k = 6, pad = size, font = weight + ' ' + size + 'px ' + stack;
      var probe = document.createElement('canvas').getContext('2d');
      probe.font = font;
      var W = Math.ceil(probe.measureText(text).width + pad * 2) * k, H = Math.ceil(size * 3) * k;
      var c = document.createElement('canvas');
      c.width = W; c.height = H;
      var ctx = c.getContext('2d', { willReadFrequently: true });
      ctx.setTransform(k, 0, 0, k, 0, 0);
      ctx.font = font; ctx.textAlign = 'left'; ctx.textBaseline = 'alphabetic'; ctx.fillStyle = '#000';
      var ox = pad, oy = size * 2;
      ctx.fillText(text, ox, oy);
      var d = ctx.getImageData(0, 0, W, H).data;
      var x0 = W, x1 = -1, y0 = H, y1 = -1, sx = 0, sy = 0, sum = 0;
      for (var y = 0; y < H; y++) {
        for (var x = 0; x < W; x++) {
          var a = d[(y * W + x) * 4 + 3];
          if (!a) continue;
          sx += a * (x + 0.5); sy += a * (y + 0.5); sum += a;
          if (a >= 128) { if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; }
        }
      }
      // A browser that blocks canvas reads answers blank or noisy pixels.
      if (sum && x1 >= 0 && x1 - x0 + 1 <= 0.9 * W && y1 - y0 + 1 <= 0.9 * H) {
        var px = (wx * (sx / sum) + (1 - wx) * ((x0 + x1 + 1) / 2)) / k;
        var py = (wy * (sy / sum) + (1 - wy) * ((y0 + y1 + 1) / 2)) / k;
        out = [ox - px, oy - py];
      }
    } catch (e) { out = null; }
    inkCache[key] = out;
    return out;
  }
  // Re-render once the brand fonts are in, so the measurement is of the
  // font the text is drawn in.
  function useFonts() {
    var st = React.useState(fontEpoch);
    React.useEffect(function () {
      if (!document.fonts || !document.fonts.load) return undefined;
      var alive = true;
      Promise.all([
        document.fonts.load('800 20px "Bricolage Grotesque Variable"', 'ABCF'),
        document.fonts.load('700 12px "Inter Variable"', '0123456789k.'),
      ]).then(function () { fontEpoch = 1; if (alive) st[1](1); }, function () {});
      return function () { alive = false; };
    }, []);
    return st[0];
  }
  // <text> placed so it looks centered on (x, y).
  function CenteredText(p) {
    var o = inkOrigin(p.text, p.weight, p.size, p.stack, p.wx, p.wy);
    if (!o) {
      return h('text', { className: p.className, x: p.x, y: p.y, textAnchor: 'middle', dominantBaseline: 'central', style: { fontSize: p.size + 'px' } }, p.text);
    }
    return h('text', { className: p.className, x: p.x + o[0], y: p.y + o[1], style: { fontSize: p.size + 'px' } }, p.text);
  }

  function GradeLetter(p) {
    var n = NUDGE[p.grade];
    return h('span', {
      className: cx('ds-letter', p.className),
      style: n ? { display: 'inline-block', transform: 'translate(' + n[0] + 'em, ' + n[1] + 'em)' } : undefined,
    }, p.grade || p.fallback || '\u2013');
  }

  function Icon(p) {
    return h('svg', {
      className: cx('ds-icon', p.className), viewBox: p.viewBox || '0 0 24 24', fill: 'none', stroke: 'currentColor',
      strokeWidth: p.strokeWidth || 2, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': 'true',
    }, p.children);
  }
  var ICON = {
    pests: [h('ellipse', { key: 1, cx: 12, cy: 13, rx: 4.5, ry: 6 }), h('path', { key: 2, d: 'M12 7V4M9 9 5 7M15 9l4-2M7.5 13H4M16.5 13H20M9 17l-3 3M15 17l3 3' })],
    temp: [h('path', { key: 1, d: 'M14 14.76V3.5a2.5 2.5 0 0 0-5 0v11.26a4.5 4.5 0 1 0 5 0z' })],
    hygiene: [h('path', { key: 1, d: 'M12 2.7 6.3 8.4a8 8 0 1 0 11.4 0z' })],
    equipment: [h('path', { key: 1, d: 'M14.7 6.3a4 4 0 0 0-5.4 5.4L3 18l3 3 6.3-6.3a4 4 0 0 0 5.4-5.4l-2.5 2.5-2.5-.5-.5-2.5z' })],
    docs: [h('rect', { key: 1, x: 5, y: 3, width: 14, height: 18, rx: 2 }), h('path', { key: 2, d: 'M9 8h6M9 12h6M9 16h4' })],
    nearMe: [h('path', { key: 1, d: 'M12 21s-7-6.2-7-11.5A7 7 0 0 1 19 9.5C19 14.8 12 21 12 21z' }), h('circle', { key: 2, cx: 12, cy: 9.5, r: 2.5 })],
    share: [h('circle', { key: 1, cx: 18, cy: 5, r: 3 }), h('circle', { key: 2, cx: 6, cy: 12, r: 3 }), h('circle', { key: 3, cx: 18, cy: 19, r: 3 }), h('path', { key: 4, d: 'm8.6 13.5 6.8 4M15.4 6.5l-6.8 4' })],
    alert: [h('path', { key: 1, d: 'M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9' }), h('path', { key: 2, d: 'M10.3 21a1.94 1.94 0 0 0 3.4 0' })],
    close: [h('path', { key: 1, d: 'M6 6l12 12M18 6 6 18' })],
    chevron: [h('path', { key: 1, d: 'M6 9l6 6 6-6' })],
    info: [h('circle', { key: 1, cx: 12, cy: 12, r: 9 }), h('path', { key: 2, d: 'M12 11v5M12 7.5v.5' })],
    directions: [h('path', { key: 1, d: 'M3 11l18-8-8 18-2-8-8-2z' })],
  };

  // One drawing at every size.
  function BrandMark(p) {
    return h('svg', { className: p.className, style: p.style, viewBox: '5 6.2 90 90', 'aria-hidden': 'true' },
      h('path', {
        d: 'M50 12.6 L80.4 22.8 L80.4 47 C80.4 68.6 67.6 82.4 50 89.8 C32.4 82.4 19.6 68.6 19.6 47 L19.6 22.8 Z',
        fill: 'currentColor', stroke: 'currentColor', strokeWidth: 12, strokeLinejoin: 'round',
      }),
      h('g', { transform: 'translate(2.2 -1.5)' },
        h('path', {
          d: 'M27.5 53 L42 67.5 L55.38 52.64', fill: 'none', strokeWidth: 12.5, strokeLinecap: 'round', strokeLinejoin: 'round',
          style: { stroke: 'var(--on-dark)' },
        }),
        h('path', {
          transform: 'translate(60.07 47.44) rotate(42)',
          d: 'M-6.25 9 C-6.25 3.15 -7.2 3 -7.2 0 L-7.2 -2.4 L-6.85 -11.3 Q-6.85 -12.5 -5.65 -12.5 L-5.35 -12.5 Q-4.15 -12.5 -4.15 -11.3 L-3.8 -2.4 A1.05 1.05 0 0 0 -1.7 -2.4 L-1.35 -11.3 Q-1.35 -12.5 -0.15 -12.5 L0.15 -12.5 Q1.35 -12.5 1.35 -11.3 L1.7 -2.4 A1.05 1.05 0 0 0 3.8 -2.4 L4.15 -11.3 Q4.15 -12.5 5.35 -12.5 L5.65 -12.5 Q6.85 -12.5 6.85 -11.3 L7.2 -2.4 L7.2 0 C7.2 3 6.25 3.15 6.25 9 Z',
          style: { fill: 'var(--on-dark)' },
        })));
  }

  function BrandLockup(p) {
    var variant = p.variant || 'pill';
    var href = p.href || '/about/';
    if (variant === 'mark') {
      var size = p.size || 32;
      return h('a', { className: 'ds-brand ds-brand--mark', href: href, 'aria-label': 'DineScores: how grades work' },
        h(BrandMark, { className: 'ds-brand__mark', style: { width: size, height: size } }));
    }
    if (variant === 'shield') {
      return h('a', { className: 'ds-brand ds-brand--shield', 'data-theme': 'dark', href: href, 'aria-label': 'DineScores: how grades work' },
        h(BrandMark, { className: 'ds-brand__mark' }));
    }
    return h('a', { className: cx('ds-brand', 'ds-brand--' + variant), 'data-theme': variant === 'pill' ? 'dark' : undefined, href: href, 'aria-label': 'DineScores: how grades work' },
      h(BrandMark, { className: 'ds-brand__mark' }),
      h('span', { className: 'ds-brand__word' }, 'Dine', h('span', { className: 'ds-brand__scores' }, 'Scores')));
  }

  function Button(p) {
    var variant = p.variant || 'secondary';
    var iconOnly = !!p.icon && !p.children;
    var props = {
      className: cx('ds-btn', 'ds-btn--' + variant, p.size === 'sm' && 'ds-btn--sm', iconOnly && 'ds-btn--icon'),
      onClick: p.onClick, disabled: p.disabled, 'aria-label': p.ariaLabel,
    };
    var kids = [
      p.icon && ICON[p.icon] ? h(Icon, { key: 'i' }, ICON[p.icon]) : null,
      p.children ? h('span', { key: 'l', className: 'ds-label' }, p.children) : null,
    ];
    if (p.href) { props.href = p.href; return h('a', props, kids); }
    props.type = p.type || 'button';
    return h('button', props, kids);
  }

  function Tag(p) {
    return h('span', { className: 'ds-tag' }, p.children);
  }

  function GradeTile(p) {
    var size = p.size === 'sm' ? 'sm' : 'md';
    return h('div', {
      className: cx('ds-grade-tile', 'ds-grade-tile--' + size, 'ds-tone-' + tone(p.grade)),
      role: 'img', 'aria-label': p.grade ? 'Grade ' + p.grade + ': ' + gradeLabel(p.grade) : UNRATED_LABEL,
    }, h(GradeLetter, { grade: p.grade }));
  }

  function FilterChip(p) {
    var nearMe = !!p.nearMe, grade = p.grade, active = !!p.active;
    var label = p.label || (nearMe ? 'Low scores near me' : grade ? gradeLabel(grade) : '');
    var activeClass = !active ? null : nearMe ? 'ds-tone-f' : grade ? 'ds-tone-' + tone(grade) : 'is-active';
    var inner;
    if (nearMe) {
      inner = [h(Icon, { key: 'i', strokeWidth: 2.2 }, ICON.nearMe), h('span', { key: 'l', className: 'ds-label' }, label)];
    } else if (grade) {
      inner = [
        h('span', { key: 't', className: cx('ds-chip__tile', active ? 'ds-inv-' + tone(grade) : 'ds-tone-' + tone(grade)), 'aria-hidden': 'true' }, h(GradeLetter, { grade: grade })),
        p.compact ? null : h('span', { key: 'l', className: 'ds-label' }, label),
      ];
    } else {
      inner = h('span', { className: 'ds-label' }, label);
    }
    return h('button', {
      type: 'button',
      className: cx('ds-chip', grade && 'ds-chip--grade', grade && p.compact && 'ds-chip--compact', activeClass),
      'aria-pressed': active, onClick: p.onClick,
      'aria-label': grade ? 'Grade ' + grade + ': ' + gradeLabel(grade) : undefined,
      title: grade ? 'Grade ' + grade + ': ' + gradeLabel(grade) : undefined,
    }, inner);
  }

  function RestaurantRow(p) {
    var tags = p.tags || [];
    return h('button', { type: 'button', className: cx('ds-row', p.selected && 'is-selected'), onClick: p.onClick },
      h(GradeTile, { grade: p.grade, size: 'sm' }),
      h('span', { className: 'ds-row__text' },
        h('span', { className: 'ds-row__name' }, p.name),
        p.address ? h('span', { className: 'ds-row__address' }, p.address) : null,
        h('span', { className: 'ds-row__meta' },
          p.inspected ? h('span', { className: 'ds-row__date' }, 'Inspected ' + p.inspected) : null,
          tags.map(function (t, i) { return h(Tag, { key: i }, t); }))));
  }

  function CardHeader(p) {
    var grade = p.grade, t = tone(grade), tags = p.tags || [];
    return h('header', { className: cx('ds-hero', 'ds-tone-' + t, p.buttons === false && 'ds-hero--bare') },
      h('span', { className: 'ds-hero__mark', 'aria-hidden': 'true' }, grade || '\u2013'),
      p.buttons === false ? null : h('div', { className: 'ds-hero__buttons' },
        h('button', { type: 'button', className: 'ds-glass ds-glass--btn', 'aria-label': 'Get an email if this grade changes' }, h(Icon, null, ICON.alert), h('span', { className: 'ds-label' }, 'Alert')),
        h('button', { type: 'button', className: 'ds-glass ds-glass--btn', 'aria-label': 'Share a link' }, h(Icon, null, ICON.share), h('span', { className: 'ds-label' }, 'Share')),
        h('button', { type: 'button', className: 'ds-glass ds-glass--btn ds-glass--round', 'aria-label': 'Close' }, h(Icon, null, ICON.close))),
      h('div', { className: 'ds-hero__row' },
        h('div', { className: 'ds-glass ds-hero__pill' },
          h('span', { className: cx('ds-hero__disc', 'ds-inv-' + t) }, h(GradeLetter, { grade: grade })),
          h('span', { className: 'ds-label' }, gradeLabel(grade))),
        tags.map(function (tag, i) {
          return h('span', { key: i, className: 'ds-glass ds-hero__tag' }, h('span', { className: 'ds-label' }, tag));
        })),
      h('h2', { className: 'ds-hero__name' }, p.name),
      p.address ? h('a', { className: 'ds-hero__line ds-hero__address', href: p.mapsUrl || '#' }, p.address) : null,
      p.meta ? h('p', { className: 'ds-hero__line' }, p.meta) : null);
  }

  function Note(p) {
    return h('div', { className: 'ds-note', role: 'note' },
      h(Icon, null, ICON.info),
      h('p', { className: 'ds-note__text' }, p.children));
  }

  function Panel(p) {
    return h('section', { className: 'ds-panel' },
      p.title ? h('div', { className: 'ds-panel__head' },
        h('h3', { className: 'ds-panel__title' }, p.title),
        p.aside ? h('span', { className: 'ds-panel__aside' }, p.aside) : null) : null,
      p.children);
  }

  var ISSUES = {
    pests: { label: 'Pests', hint: 'Signs of pests' },
    temp: { label: 'Temperature', hint: 'Held too warm or cold' },
    hygiene: { label: 'Hygiene', hint: 'Handwashing, cleaning' },
    equipment: { label: 'Equipment', hint: 'Repairs or upkeep' },
    docs: { label: 'Paperwork', hint: 'Permits, certificates' },
  };
  function IssueTile(p) {
    var key = ISSUES[p.type] ? p.type : 'equipment';
    var t = ISSUES[key];
    return h('div', { className: 'ds-issue' },
      h(Icon, { className: 'ds-issue__icon' }, ICON[key]),
      h('div', { className: 'ds-issue__text' },
        h('div', { className: 'ds-issue__label' }, t.label),
        h('div', { className: 'ds-issue__hint' }, t.hint)));
  }

  var SEVERITY = { CRITICAL: ['serious', 'Serious'], WARNING: ['moderate', 'Moderate'], INFO: ['minor', 'Minor'] };
  function SeverityTag(p) {
    var s = SEVERITY[p.severity] || SEVERITY.INFO;
    return h('span', { className: cx('ds-sev', 'ds-sev--' + s[0]) }, s[1]);
  }

  function FindingRow(p) {
    var st = React.useState(!!p.defaultExpanded);
    var open = st[0], setOpen = st[1];
    return h('div', { className: 'ds-finding' },
      h('button', { type: 'button', className: 'ds-finding__row', 'aria-expanded': open, onClick: function () { setOpen(!open); } },
        h(SeverityTag, { severity: p.severity }),
        h('span', { className: 'ds-finding__title' }, p.title),
        h(Icon, { className: cx('ds-finding__chev', open && 'is-open') }, ICON.chevron)),
      open && p.detail ? h('div', { className: 'ds-finding__detail' },
        h('span', { className: 'ds-finding__source' }, p.fromNote ? "From the inspector's notes" : "Inspector's report"),
        p.detail) : null);
  }

  var BAR_HEIGHT = { A: 72, B: 56, C: 40, F: 24 };
  function VisitBars(p) {
    var visits = (p.visits || []).slice().sort(function (a, b) { return a.date < b.date ? -1 : a.date > b.date ? 1 : 0; });
    var st = React.useState(p.selected != null ? p.selected : visits.length ? visits[visits.length - 1].date : null);
    var sel = st[0], setSel = st[1];
    return h('div', { className: 'ds-bars', role: 'tablist', 'aria-label': 'Inspections, oldest to newest' },
      visits.map(function (v, i) {
        var t = new Date(String(v.date).slice(0, 10) + 'T12:00:00');
        var year = t.getFullYear();
        var prev = i > 0 ? new Date(String(visits[i - 1].date).slice(0, 10) + 'T12:00:00').getFullYear() : null;
        var on = v.date === sel;
        return h('button', {
          key: v.date, type: 'button', role: 'tab', 'aria-selected': on, title: v.date,
          'aria-label': 'Grade ' + v.grade + ', ' + t.toLocaleDateString('en-US', { month: 'long', year: 'numeric' }) + ': show what they found',
          className: cx('ds-bars__col', on && 'is-on'),
          onClick: function () { setSel(v.date); if (p.onSelect) p.onSelect(v.date); },
        },
          h('span', { className: cx('ds-bars__bar', 'ds-tone-' + tone(v.grade)), style: { height: (BAR_HEIGHT[v.grade] || 24) + 'px' } },
            h(GradeLetter, { grade: v.grade, fallback: '' })),
          h('span', { className: 'ds-bars__month' }, t.toLocaleDateString('en-US', { month: 'short' })),
          h('span', { className: cx('ds-bars__year', !(i === 0 || year !== prev) && 'is-hidden') }, String(year)));
      }));
  }

  // A restaurant on the map. The letter is 0.625 of the disc, like every
  // grade letter, and is measured so it looks centered in its circle.
  function MapPin(p) {
    useFonts();
    var r = Math.max(11, p.radius || 16);
    var halo = p.selected ? r + 7 : 0;
    var pad = Math.max(halo + 1, r + 3);
    var w = pad * 2;
    var letter = p.grade || '?';
    var wx = letter === 'C' ? 0.2 : 0.7;
    return h('svg', {
      className: cx('ds-pin', 'ds-pin--' + tone(p.grade)), width: w, height: w, viewBox: '0 0 ' + w + ' ' + w,
      role: 'img', 'aria-label': p.grade ? 'Grade ' + p.grade + ': ' + gradeLabel(p.grade) : UNRATED_LABEL,
    },
      halo ? h('circle', { className: 'ds-pin__halo', cx: pad, cy: pad, r: halo }) : null,
      h('circle', { className: 'ds-pin__disc', cx: pad, cy: pad, r: r }),
      h(CenteredText, { className: 'ds-pin__letter', text: letter, x: pad, y: pad, size: Math.round(r * 1.25), weight: 800, stack: DISPLAY_STACK, wx: wx, wy: 0.7 }));
  }

  function donutSegment(start, end, r, r0, cls, key) {
    if (end - start === 1) end -= 0.00001;
    var a0 = 2 * Math.PI * (start - 0.25), a1 = 2 * Math.PI * (end - 0.25);
    var x0 = Math.cos(a0), y0 = Math.sin(a0), x1 = Math.cos(a1), y1 = Math.sin(a1);
    var large = end - start > 0.5 ? 1 : 0;
    return h('path', {
      key: key, className: cls,
      d: 'M ' + (r + r0 * x0) + ' ' + (r + r0 * y0) + ' L ' + (r + r * x0) + ' ' + (r + r * y0) +
        ' A ' + r + ' ' + r + ' 0 ' + large + ' 1 ' + (r + r * x1) + ' ' + (r + r * y1) +
        ' L ' + (r + r0 * x1) + ' ' + (r + r0 * y1) + ' A ' + r0 + ' ' + r0 + ' 0 ' + large + ' 0 ' + (r + r0 * x0) + ' ' + (r + r0 * y0),
    });
  }
  function MapDonut(p) {
    useFonts();
    var c = p.counts || {};
    var counts = { a: c.A || 0, b: c.B || 0, c: c.C || 0, f: c.F || 0 };
    var total = p.total != null ? p.total : counts.a + counts.b + counts.c + counts.f + (c.unrated || 0);
    counts.unrated = Math.max(0, total - counts.a - counts.b - counts.c - counts.f);
    var r = Math.max(total >= 500 ? 32 : total >= 100 ? 28 : total >= 25 ? 24 : 20, Math.round(p.minRadius || 0));
    var r0 = Math.round(r * 0.64);
    var label = total >= 10000 ? Math.round(total / 1000) + 'k' : total >= 1000 ? (total / 1000).toFixed(1) + 'k' : String(total);
    var off = 0, parts = [];
    ['a', 'b', 'c', 'f', 'unrated'].forEach(function (k) {
      if (!counts[k] || !total) return;
      parts.push(donutSegment(off / total, (off + counts[k]) / total, r, r0, 'ds-donut__' + k, k));
      off += counts[k];
    });
    var aria = total + ' restaurants: ' + counts.a + ' A (Safe), ' + counts.b + ' B (Caution), ' + counts.c + ' C (Warning), ' + counts.f + ' F (Avoid)' +
      (counts.unrated ? ', ' + counts.unrated + ' unrated' : '') + '. Tap to zoom in or list them.';
    return h('svg', { className: 'ds-donut', width: r * 2, height: r * 2, viewBox: '0 0 ' + r * 2 + ' ' + r * 2, role: 'img', 'aria-label': aria },
      parts,
      h('circle', { className: 'ds-donut__center', cx: r, cy: r, r: r0 }),
      h(CenteredText, { className: 'ds-donut__count', text: label, x: r, y: r, size: r >= 28 ? 14 : 12, weight: 700, stack: SANS_STACK, wx: 0, wy: 0 }));
  }

  var api = {
    BrandLockup: BrandLockup, Button: Button, Tag: Tag, GradeTile: GradeTile, FilterChip: FilterChip,
    RestaurantRow: RestaurantRow, CardHeader: CardHeader, Note: Note, Panel: Panel, IssueTile: IssueTile,
    SeverityTag: SeverityTag, FindingRow: FindingRow, VisitBars: VisitBars, MapPin: MapPin, MapDonut: MapDonut,
    GradeLetter: GradeLetter, BrandMark: BrandMark, GRADE_LABELS: GRADE_LABELS, gradeLabel: gradeLabel,
  };
  window.DineScores = Object.assign(window.DineScores || {}, api);
})();
