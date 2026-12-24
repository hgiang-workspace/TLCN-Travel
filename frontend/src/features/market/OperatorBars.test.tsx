import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { OperatorBars } from './OperatorBars'

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('renders the same vertical columns for reference and regular prices', async () => {
  vi.stubGlobal('ResizeObserver', class {
    notify: ResizeObserverCallback
    constructor(notify: ResizeObserverCallback) { this.notify = notify }
    observe(target: Element) {
      this.notify([{ target, contentRect: new DOMRect(0, 0, 720, 400) } as ResizeObserverEntry], this as unknown as ResizeObserver)
    }
    unobserve() {}
    disconnect() {}
  })
  const groups = [110000, 200000].map((low, i) => ({ name: 'Bus ' + i, mode: 'bus', low, high: low }))
  const view = render(<OperatorBars groups={groups} metric="price" reference />)
  const bars = () => [...view.container.querySelectorAll('.recharts-bar-rectangle path')].map(el => el.getAttribute('d'))
  expect(await screen.findByText('110k')).toBeTruthy()
  expect(view.container.querySelector('.recharts-label-list')?.textContent).toContain('200k')
  const reference = bars()
  expect(reference).toHaveLength(2)
  view.rerender(<OperatorBars groups={groups} metric="price" />)
  expect(bars()).toEqual(reference)
})
