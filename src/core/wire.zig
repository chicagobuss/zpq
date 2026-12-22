//! Compile-time-checked dispatch from a batch offer union to total loops into a goal accumulator.
//!
//! Each loop registered with `Wire` must take `(*Goal, View)` and return `anyerror!Goal.Reply`
//! (never an optional or bool decline). Every arm of `Offers` is checked at compile time, even
//! arms unused at a given call site.

fn pick(comptime G: type, comptime View: type, comptime loops: anytype) fn (*G, View) anyerror!G.Reply {
    comptime var hit: ?usize = null;
    inline for (loops, 0..) |f, i| {
        const sig = @typeInfo(@TypeOf(f)).@"fn";
        if (sig.param_types.len == 2 and sig.param_types[0] == *G and sig.param_types[1] == View) {
            if (sig.return_type != (anyerror!G.Reply)) {
                @compileError("loop must return the promised receipt; silent decline forbidden");
            }
            if (hit != null) @compileError("ambiguous loop for " ++ @typeName(View));
            hit = i;
        }
    }
    return loops[hit orelse @compileError("no total loop for " ++ @typeName(View) ++ " -> " ++ @typeName(G))];
}

pub fn Wire(comptime Offers: type, comptime Goal: type, comptime loops: anytype) type {
    comptime {
        if (!@hasDecl(Goal, "Reply")) @compileError(@typeName(Goal) ++ " must declare pub const Reply");
        for (@typeInfo(Offers).@"union".field_types) |field| _ = pick(Goal, field, loops);
    }
    return struct {
        pub fn send(g: *Goal, offer: Offers) anyerror!Goal.Reply {
            switch (offer) {
                inline else => |view| {
                    const loop = comptime pick(Goal, @TypeOf(view), loops);
                    return loop(g, view);
                },
            }
        }
    };
}
