/**
 * The map's "show my location" button (a MapLibre IControl).
 *
 * It replaces maplibregl.GeolocateControl, which disables its button for
 * good after a single PERMISSION_DENIED: a dismissed prompt, iOS Location
 * Services switched off, or "Don't Allow" on the on-load prompt left it
 * greyed out ("Location not available") until a reload, even though the
 * browser would happily ask again. This button is never disabled. Every tap
 * asks the browser again (which re-prompts wherever the browser allows it),
 * zooms to the user, and keeps them in view live as fixes arrive, until
 * they pan or zoom the map themselves. A tap after that re-centers.
 *
 * Following moves the camera only when the user nears the edge of the view
 * or a sharper fix allows a closer zoom (`followMoveNeeded`). It used to
 * re-center on every fix, and a phone's fix wanders by tens of meters every
 * second or two while standing still: the map drifted constantly, and the
 * pins around the user changed size with it (2026-12-18).
 *
 * Reuses the stock control's class names, so the stock icon, its blue
 * following/background states and its spinner apply unchanged.
 *
 * Options:
 *   onFix({ lat, lng, accuracy })  every fix from the watch
 *   onError(kind)                  'denied' | 'unavailable' | 'unsupported',
 *                                  only for a tap that found no location
 *   getOffset()                    [x, y] px to shift the center by, so the
 *                                  user lands in the part of the map not
 *                                  hidden by the sidebar, header or sheet
 */

// Street level, about 800m across a phone screen: the restaurants around
// the user show as individual grade markers rather than clusters.
const LOCATE_ZOOM = 15;
// Never zoom out past this for a coarse (IP or cell tower) fix.
const LOCATE_MIN_ZOOM = 10;
// While following, a fix moves the camera only once the user is this share
// of the view's shorter side (and at least FOLLOW_MIN_PX) away from where
// the camera put them, or a sharper fix allows FOLLOW_ZOOM_STEP more zoom.
const FOLLOW_SHARE = 0.25;
const FOLLOW_MIN_PX = 60;
const FOLLOW_ZOOM_STEP = 0.5;

/**
 * Whether a follow-mode fix should move the camera: `dx`, `dy` are the
 * fix's pixel distance from the point the camera keeps the user on,
 * `width` and `height` the map's size, `zoomGain` how much closer the fix's
 * accuracy now allows. Pure, for `node tests/test_locate_follow.mjs`.
 */
export function followMoveNeeded({ dx, dy, width, height, zoomGain = 0 }) {
  if (zoomGain >= FOLLOW_ZOOM_STEP) return true;
  const limit = Math.max(FOLLOW_MIN_PX, FOLLOW_SHARE * Math.min(width, height));
  return Math.hypot(dx, dy) > limit;
}

const BUTTON_CLASS = 'maplibregl-ctrl-geolocate';
const STATE_CLASSES = {
  off: [],
  waiting: ['maplibregl-ctrl-geolocate-waiting'],
  follow: ['maplibregl-ctrl-geolocate-active'],
  background: ['maplibregl-ctrl-geolocate-background'],
};

export default class LocateControl {
  constructor({ onFix, onError, getOffset } = {}) {
    this._onFix = onFix;
    this._onErrorCb = onError;
    this._getOffset = getOffset;
    this._state = 'off'; // off | waiting | follow | background
    this._watchId = null;
    this._last = null; // latest GeolocationPosition
    this._recenter = false; // the next fix answers a tap
    this._retried = false; // a failed tap gets one more, coarser ask
  }

  onAdd(map) {
    this._map = map;
    this._container = document.createElement('div');
    this._container.className = 'maplibregl-ctrl maplibregl-ctrl-group';
    const button = document.createElement('button');
    button.type = 'button';
    button.className = BUTTON_CLASS;
    const icon = document.createElement('span');
    icon.className = 'maplibregl-ctrl-icon';
    icon.setAttribute('aria-hidden', 'true');
    button.appendChild(icon);
    button.addEventListener('click', this._onClick);
    this._button = button;
    this._container.appendChild(button);
    this._setState('off');
    map.on('movestart', this._onMoveStart);
    return this._container;
  }

  onRemove() {
    this._clearWatch();
    this._map.off('movestart', this._onMoveStart);
    this._container.remove();
    this._map = null;
  }

  _onClick = () => {
    if (!navigator.geolocation) {
      this._report('unsupported');
      return;
    }
    if (this._state === 'waiting') return; // already asking
    if (this._watchId !== null && this._last) {
      // Already watching: jump straight to the latest fix and follow again
      this._setState('follow');
      this._moveCamera(this._last, true);
      return;
    }
    this._recenter = true;
    this._retried = false;
    this._setState('waiting');
    this._watchId = navigator.geolocation.watchPosition(this._onPosition, this._onPositionError, {
      enableHighAccuracy: true,
      maximumAge: 5000,
      timeout: 20000,
    });
  };

  /** The same as a tap on the button (the map's "Show restaurants near me" prompt). */
  locate() {
    this._onClick();
  }

  _onPosition = pos => {
    if (!this._map) return;
    this._last = pos;
    if (this._state === 'waiting') this._setState('follow');
    if (this._state === 'follow') {
      this._moveCamera(pos, this._recenter);
      this._recenter = false;
    }
    if (this._onFix) {
      this._onFix({ lat: pos.coords.latitude, lng: pos.coords.longitude, accuracy: pos.coords.accuracy });
    }
  };

  _onPositionError = err => {
    if (!this._map) return;
    const denied = err && err.code === 1;
    // A slow or missed reading while already tracking is not worth an
    // alarm: keep the watch and the last fix.
    if (!denied && this._last) return;
    this._clearWatch();
    // iPhones answer POSITION_UNAVAILABLE or a timeout now and then where a
    // second ask a moment later works, and a precise (GPS) fix indoors can
    // take longer than the timeout: ask once more for any fix, Wi-Fi or
    // cell tower included, before saying it failed.
    if (!denied && !this._retried) {
      this._retried = true;
      this._watchId = navigator.geolocation.watchPosition(this._onPosition, this._onPositionError, {
        enableHighAccuracy: false,
        maximumAge: 600000,
        timeout: 15000,
      });
      return;
    }
    this._last = null;
    this._setState('off');
    this._report(denied ? 'denied' : 'unavailable');
  };

  // Any camera move this control did not make (a drag, a pinch, picking a
  // city) hands the camera back to the user: the location keeps updating,
  // the camera stops following. map.resize() (a phone's address bar sliding
  // away) also fires movestart, untagged, and its 'resize' event follows in
  // the same tick, so wait one microtask to tell the two apart.
  _onMoveStart = e => {
    if (e.geolocateSource || this._state !== 'follow') return;
    const map = this._map;
    let resized = false;
    const onResize = () => { resized = true; };
    map.once('resize', onResize);
    queueMicrotask(() => {
      map.off('resize', onResize);
      if (!resized && this._state === 'follow') this._setState('background');
    });
  };

  _moveCamera(pos, recenter) {
    const map = this._map;
    const { latitude, longitude, accuracy } = pos.coords;
    const fit = accuracyZoom(map, latitude, accuracy);
    const zoom = map.getZoom();
    // A tap goes to street level (or stays closer if already there), but
    // never closer than the fix's accuracy supports. Follow updates only
    // ever zoom IN, as accuracy improves, so walking never jolts the zoom.
    const target = recenter
      ? Math.min(Math.max(zoom, LOCATE_ZOOM), fit)
      : Math.max(zoom, Math.min(LOCATE_ZOOM, fit));
    const offset = this._getOffset ? this._getOffset() : [0, 0];
    // A follow update leaves the camera alone while the user is still well
    // inside the view (a moment's GPS wander is not a walk), unless the map
    // is still moving from an earlier update
    if (!recenter && !map.isMoving()) {
      const el = map.getContainer();
      const p = map.project([longitude, latitude]);
      const needed = followMoveNeeded({
        dx: p.x - (el.clientWidth / 2 + offset[0]),
        dy: p.y - (el.clientHeight / 2 + offset[1]),
        width: el.clientWidth,
        height: el.clientHeight,
        zoomGain: target - zoom,
      });
      if (!needed) return;
    }
    map.easeTo({
      center: [longitude, latitude],
      zoom: Math.min(Math.max(target, LOCATE_MIN_ZOOM), map.getMaxZoom()),
      offset,
      duration: recenter ? 900 : 600,
    }, { geolocateSource: true });
  }

  _setState(state) {
    this._state = state;
    const b = this._button;
    for (const list of Object.values(STATE_CLASSES)) b.classList.remove(...list);
    b.classList.add(...STATE_CLASSES[state]);
    const following = state === 'follow';
    const title = following ? 'Following your location'
      : state === 'waiting' ? 'Finding your location…'
        : 'Show my location';
    b.title = title;
    b.setAttribute('aria-label', title);
    b.setAttribute('aria-pressed', following ? 'true' : 'false');
  }

  _clearWatch() {
    if (this._watchId !== null) navigator.geolocation.clearWatch(this._watchId);
    this._watchId = null;
  }

  _report(kind) {
    if (this._onErrorCb) this._onErrorCb(kind);
  }
}

// The zoom at which the fix's accuracy circle spans about half the map's
// shorter side (512px tiles, Web Mercator). A precise phone fix allows far
// more than LOCATE_ZOOM; a coarse fix shows the whole area it could be in.
function accuracyZoom(map, lat, accuracy) {
  const el = map.getContainer();
  const side = Math.max(Math.min(el.clientWidth, el.clientHeight), 200);
  const radius = Math.max(accuracy || 0, 10);
  const metersAcross = 40075016.686 * Math.cos((lat * Math.PI) / 180) * side / 512;
  return Math.log2(metersAcross / (4 * radius));
}
