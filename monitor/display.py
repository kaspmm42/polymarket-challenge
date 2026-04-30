import asyncio
from rich.live import Live
from rich.table import Table
from rich.panel import Panel
from rich import box
from feeds.state import MarketState

def _build_panel(state: MarketState) -> Panel:
    with state.lock:
        bankroll   = state.bankroll
        bid        = state.best_bid
        ask        = state.best_ask
        up_price   = state.up_token_price
        down_price = state.down_token_price
        pos_open   = state.position_open
        pos_side   = state.position_side
        pos_size   = state.position_size
        ema_fast   = state.ema_fast
        ema_slow   = state.ema_slow

    t = Table(box=box.SIMPLE, show_header=False, padding=(0, 1))
    t.add_column("Key",   style="bold cyan", width=20)
    t.add_column("Value", style="white",     width=24)

    t.add_row("Bankroll",      f"[green]{bankroll:.2f} USDC[/green]")
    t.add_row("BTC Bid/Ask",   f"{bid:.0f} / {ask:.0f}")
    t.add_row("UP token",      f"{up_price:.4f}")
    t.add_row("DOWN token",    f"{down_price:.4f}")
    t.add_row("EMA fast/slow", f"{ema_fast:.0f} / {ema_slow:.0f}")
    if pos_open:
        t.add_row("Position", f"[yellow]{pos_side} {pos_size:.2f} USDC[/yellow]")
    else:
        t.add_row("Position", "[dim]none[/dim]")

    return Panel(t, title="[bold]Polymarket Challenge Bot[/bold]", border_style="blue")

async def run_display(state: MarketState):
    with Live(refresh_per_second=1) as live:
        while True:
            live.update(_build_panel(state))
            await asyncio.sleep(1)
