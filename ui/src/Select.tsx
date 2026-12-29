import { useEffect, useId, useRef, useState } from 'react'

export type Option<T> = { value: T; label: string }

/** Dropdown drawn by the app, so it matches the design in both themes on every system. */
export function Select<T extends string | number>({ label, value, options, onChange, disabled }: {
  label: string
  value: T
  options: Option<T>[]
  onChange: (v: T) => void
  disabled?: boolean
}) {
  const [open, setOpen] = useState(false)
  const [up, setUp] = useState(false)
  const [active, setActive] = useState(0)
  const root = useRef<HTMLDivElement>(null)
  const list = useRef<HTMLDivElement>(null)
  const id = useId()
  const current = options.find((o) => o.value === value)

  useEffect(() => {
    if (!open) return
    const outside = (e: PointerEvent) => !root.current?.contains(e.target as Node) && setOpen(false)
    addEventListener('pointerdown', outside)
    return () => removeEventListener('pointerdown', outside)
  }, [open])
  useEffect(() => {
    if (open) list.current?.children[active]?.scrollIntoView({ block: 'nearest' })
  }, [open, active])

  const show = () => {
    const box = root.current!.getBoundingClientRect()
    const need = Math.min(264, options.length * 36 + 12)
    setUp(innerHeight - box.bottom < need && box.top > innerHeight - box.bottom)
    setActive(Math.max(0, options.findIndex((o) => o.value === value)))
    setOpen(true)
  }
  const pick = (o?: Option<T>) => {
    if (o) onChange(o.value)
    setOpen(false)
  }
  const onKey = (e: React.KeyboardEvent) => {
    if (!open) {
      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault()
        show()
      }
      return
    }
    if (e.key === 'Tab') return setOpen(false)
    // Escape closes only the menu, not the panel around it.
    if (e.key === 'Escape') {
      e.stopPropagation()
      setOpen(false)
    } else if (e.key === 'ArrowDown') setActive((a) => Math.min(a + 1, options.length - 1))
    else if (e.key === 'ArrowUp') setActive((a) => Math.max(a - 1, 0))
    else if (e.key === 'Home') setActive(0)
    else if (e.key === 'End') setActive(options.length - 1)
    else if (e.key === 'Enter' || e.key === ' ') pick(options[active])
    else if (e.key.length === 1) {
      const next = options.findIndex((o) => o.label.toLowerCase().startsWith(e.key.toLowerCase()))
      if (next >= 0) setActive(next)
    } else return
    e.preventDefault()
  }

  return (
    <div className="select" ref={root}>
      <button
        type="button"
        className="select-trigger"
        role="combobox"
        aria-label={label}
        aria-expanded={open}
        aria-controls={id}
        aria-activedescendant={open ? `${id}-${active}` : undefined}
        disabled={disabled}
        onClick={() => (open ? setOpen(false) : show())}
        onKeyDown={onKey}
      >
        <span className="ellipsis">{current?.label ?? <span className="mute">Choose one</span>}</span>
        <Tick d="M3.5 6l4.5 4.5L12.5 6" />
      </button>
      {open && (
        // preventDefault stops a surrounding <label> from clicking the trigger again.
        <div className={up ? 'select-menu up' : 'select-menu'} role="listbox" id={id} ref={list} onClick={(e) => e.preventDefault()}>
          {options.map((o, i) => (
            <div
              key={o.value}
              id={`${id}-${i}`}
              role="option"
              aria-selected={o.value === value}
              className={i === active ? 'option active' : 'option'}
              onPointerEnter={() => setActive(i)}
              onPointerDown={(e) => e.preventDefault()}
              onClick={() => pick(o)}
            >
              <span className="ellipsis">{o.label}</span>
              {o.value === value && <Tick d="M3 8.5l3.5 3.5L13 5" />}
            </div>
          ))}
          {!options.length && <div className="option mute">Nothing to choose</div>}
        </div>
      )}
    </div>
  )
}

const Tick = ({ d }: { d: string }) => (
  <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
    <path d={d} />
  </svg>
)
