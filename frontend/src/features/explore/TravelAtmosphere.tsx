import './atmosphere.css'

/** Decorative scenery only: no geographic or weather information. */
export function TravelAtmosphere({ compact = false }: { compact?: boolean }) {
  return <div className={`travel-atmosphere ${compact ? 'atmosphere-compact' : 'atmosphere-wide'}`} aria-hidden="true">
    <div className="atmosphere-glow" />
    <div className="atmosphere-mist mist-a" /><div className="atmosphere-mist mist-b" />
    <svg className="atmosphere-landscape" viewBox="0 0 1440 700" preserveAspectRatio="xMidYMax slice">
      <path className="far-mountains" d="M0 390 110 250 170 302 300 120 430 290 510 215 670 385 810 280 960 410 1120 220 1270 355 1360 260 1440 340V700H0Z" />
      <path className="near-mountains" d="M0 475 100 390 230 440 360 300 530 470 670 385 860 515 1020 405 1200 475 1320 370 1440 445V700H0Z" />
      <path className="coastal-sand" d="M0 610Q260 520 510 595T980 575T1440 600V700H0Z" />
      <path className="atmosphere-sea" d="M0 640Q260 560 540 625T1000 610T1440 625V700H0Z" />
      <g className="shore-wave wave-a"><path d="M-200 633Q50 593 300 623T800 628T1300 615T1800 628" /></g>
      <g className="shore-wave wave-b"><path d="M-200 660Q50 620 300 650T800 655T1300 642T1800 655" /></g>
      <g className="shore-wave wave-c"><path d="M-200 688Q50 648 300 678T800 683T1300 670T1800 683" /></g>
      {(compact ? [{ x: 545, y: 640, s: .9 }, { x: 630, y: 660, s: .7 }, { x: 880, y: 640, s: 1.1 }] : [{ x: 45, y: 647, s: 1.1 }, { x: 125, y: 625, s: .8 }, { x: 214, y: 640, s: .65 }, { x: 1300, y: 640, s: .8 }, { x: 1400, y: 655, s: 1.2 }]).map(({ x, y, s }, i) => <g key={x} transform={`translate(${x} ${y}) scale(${s})`}>
        <g className="wind-tree" style={{ animationDelay: `${i * -.9}s` }}>
          <path className="tree-trunk" d="M-5 0Q3-65-2-145H5Q15-65 6 0Z" />
          <path className="tree-crown" d="M0-235-48-145H-28L-65-91H-38L-80-35Q0-48 80-35L38-91H65L28-145H48Z" />
          <path className="tree-light" d="M0-235-48-145H-28L-65-91H-38L-80-35 0-55Z" />
        </g>
      </g>)}
      <g className="wind-strokes"><path d="M60 370q90-20 160 0m-110 18q80-15 140 0M1180 420q90-20 170 0m-140 20q70-15 110 0" /></g>
      <g className="travel-birds"><path d="M1080 200q10-12 20 0 10-12 20 0m25 24q7-9 14 0 7-9 14 0" /></g>
    </svg>
    <div className="ambient-leaves">{Array.from({ length: compact ? 6 : 12 }, (_, i) => <span key={i} style={{ left: `${(i * 29 + 7) % 100}%`, animationDelay: `${i * -2.7}s`, animationDuration: `${15 + i % 4 * 3}s` }} />)}</div>
    {compact && <div className="sidebar-travel-copy"><span>HÍT THỞ MỘT CHÚT THIÊN NHIÊN</span><p>Gió đưa ta đi,<br />đến những miền xanh.</p><small>Phong cảnh minh họa</small></div>}
  </div>
}
