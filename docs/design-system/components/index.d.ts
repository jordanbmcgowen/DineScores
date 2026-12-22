import type * as React from 'react';

export type Grade = 'A' | 'B' | 'C' | 'F';

/** The DineScores logo: shield + "Dine" "Scores". */
export interface BrandLockupProps {
  /** "pill": the map header (default); "shield": phones; "page": the built pages' header; "mark": the shield alone, no background. */
  variant?: 'pill' | 'shield' | 'page' | 'mark';
  /** "mark" only: the shield's width and height in px. Default 32, never under 24. */
  size?: number;
  /** Where the logo links. Default "/about/" (How grades work). */
  href?: string;
}
export declare function BrandLockup(props: BrandLockupProps): React.ReactElement;

/** A pill-shaped action. One primary per screen. */
export interface ButtonProps {
  /** "primary": ink fill; "secondary" (default): outlined; "quiet": no fill. */
  variant?: 'primary' | 'secondary' | 'quiet';
  /** "sm" is 36px, for mouse layouts only. Default 44px. */
  size?: 'sm';
  /** One of the product's icons, before the label. Alone, it needs ariaLabel. */
  icon?: 'share' | 'alert' | 'close' | 'directions' | 'nearMe' | 'info' | 'chevron';
  /** Renders a link. */
  href?: string;
  disabled?: boolean;
  ariaLabel?: string;
  onClick?: (e: React.MouseEvent) => void;
  children?: React.ReactNode;
}
export declare function Button(props: ButtonProps): React.ReactElement;

/** A small neutral label: a kind, a status, an issue type. */
export interface TagProps { children?: React.ReactNode }
export declare function Tag(props: TagProps): React.ReactElement;

/** A grade letter in a square tile. */
export interface GradeTileProps {
  /** null or undefined shows "–" on grade-unrated. */
  grade?: Grade | null;
  /** "sm" 48px (lists), "md" 64px. Default "md". */
  size?: 'sm' | 'md';
}
export declare function GradeTile(props: GradeTileProps): React.ReactElement;

/** A chip in the map's filter rail. */
export interface FilterChipProps {
  /** A grade chip: tile + word. */
  grade?: Grade;
  /** The "Low scores near me" chip. */
  nearMe?: boolean;
  /** Pressed: the chip takes the grade's color (grade-f for near me; ink for a plain chip). */
  active?: boolean;
  /** Phones: the letter tile alone. */
  compact?: boolean;
  /** Overrides the word. */
  label?: string;
  onClick?: (e: React.MouseEvent<HTMLButtonElement>) => void;
}
export declare function FilterChip(props: FilterChipProps): React.ReactElement;

/** One place in the results list or search suggestions. */
export interface RestaurantRowProps {
  grade?: Grade | null;
  name: string;
  /** "street · city". */
  address?: string;
  /** A formatted date: "Dec 3, 2026". */
  inspected?: string;
  /** "School", "Reopened Nov 2", "Pests" ... */
  tags?: string[];
  selected?: boolean;
  onClick?: (e: React.MouseEvent<HTMLButtonElement>) => void;
}
export declare function RestaurantRow(props: RestaurantRowProps): React.ReactElement;

/** The grade-colored top of the restaurant card. */
export interface CardHeaderProps {
  grade?: Grade | null;
  /** The restaurant's name, up to three lines. */
  name: string;
  /** "street, city ZIP"; links to directions. */
  address?: string;
  mapsUrl?: string;
  /** "Last scored <date> · N inspections on file". */
  meta?: string;
  /** "School", "Reopened Nov 18" ... */
  tags?: string[];
  /** false hides the Alert, Share and close buttons. */
  buttons?: boolean;
}
export declare function CardHeader(props: CardHeaderProps): React.ReactElement;

/** An opaque neutral note about the source, at the top of the card. */
export interface NoteProps { children?: React.ReactNode }
export declare function Note(props: NoteProps): React.ReactElement;

/** A white rounded section of the card, with an optional heading row. */
export interface PanelProps {
  title?: React.ReactNode;
  /** Right of the title: the trend label or the visit date. */
  aside?: React.ReactNode;
  children?: React.ReactNode;
}
export declare function Panel(props: PanelProps): React.ReactElement;

/** One kind of problem the last visit found. */
export interface IssueTileProps {
  type: 'pests' | 'temp' | 'hygiene' | 'equipment' | 'docs';
}
export declare function IssueTile(props: IssueTileProps): React.ReactElement;

/** "Serious" / "Moderate" / "Minor". */
export interface SeverityTagProps {
  severity: 'CRITICAL' | 'WARNING' | 'INFO';
}
export declare function SeverityTag(props: SeverityTagProps): React.ReactElement;

/** One cited finding; opens to the inspector's words. */
export interface FindingRowProps {
  severity: 'CRITICAL' | 'WARNING' | 'INFO';
  /** The plain-English title. */
  title: string;
  /** The inspector's full text, shown when open. */
  detail?: string;
  /** The finding was counted from the inspector's notes. */
  fromNote?: boolean;
  defaultExpanded?: boolean;
}
export declare function FindingRow(props: FindingRowProps): React.ReactElement;

export interface Visit {
  /** ISO date, YYYY-MM-DD. */
  date: string;
  /** The visit's own grade. */
  grade: Grade;
}
/** The track record: one bar per scored visit. */
export interface VisitBarsProps {
  visits: Visit[];
  /** The date shown; default the newest. */
  selected?: string;
  onSelect?: (date: string) => void;
}
export declare function VisitBars(props: VisitBarsProps): React.ReactElement;

/** A restaurant on the map (SVG rendition of the MapLibre disc). */
export interface MapPinProps {
  grade?: Grade | null;
  /** Disc radius in px, 11 to 20. Default 16. */
  radius?: number;
  selected?: boolean;
}
export declare function MapPin(props: MapPinProps): React.ReactElement;

/** A cluster of restaurants: grade-mix ring and count. */
export interface MapDonutProps {
  counts: { A?: number; B?: number; C?: number; F?: number; unrated?: number };
  /** Total when it is more than the counts add up to (the rest unrated). */
  total?: number;
  /** The radius of the pins around it, so the donut is never smaller. */
  minRadius?: number;
}
export declare function MapDonut(props: MapDonutProps): React.ReactElement;

/** The grade letter with its optical nudge (helpers, no card). */
export declare function GradeLetter(props: { grade?: Grade | null; fallback?: string; className?: string }): React.ReactElement;
export declare function BrandMark(props: { className?: string }): React.ReactElement;
export declare const GRADE_LABELS: Readonly<Record<Grade, 'Safe' | 'Caution' | 'Warning' | 'Avoid'>>;
export declare function gradeLabel(grade?: Grade | null): string;

declare global {
  interface Window {
    DineScores: {
      BrandLockup: typeof BrandLockup; Button: typeof Button; Tag: typeof Tag; GradeTile: typeof GradeTile; FilterChip: typeof FilterChip; RestaurantRow: typeof RestaurantRow;
      CardHeader: typeof CardHeader; Note: typeof Note; Panel: typeof Panel; IssueTile: typeof IssueTile;
      SeverityTag: typeof SeverityTag; FindingRow: typeof FindingRow; VisitBars: typeof VisitBars;
      MapPin: typeof MapPin; MapDonut: typeof MapDonut; GradeLetter: typeof GradeLetter;
      BrandMark: typeof BrandMark; GRADE_LABELS: typeof GRADE_LABELS; gradeLabel: typeof gradeLabel;
    };
  }
}
