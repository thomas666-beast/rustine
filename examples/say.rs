use rustine::prelude::*; // brings in WaitGroup, go!, defer!, etc.
use std::time::Duration; // for the sleep length

fn say(s: &str, wg: WaitGroup) {
    // takes the text and its own handle to the counter
    defer!({
        wg.done();
    }); // run wg.done() when say() exits, like Go's defer

    for _ in 0..5 {
        // repeat five times
        rustine::runtime::sleep(Duration::from_millis(100)); // pause only this goroutine for 100 ms
        println!("{s}"); // print the text
    }
} // the deferred done() runs here, counter drops by 1

fn main() {
    let wg = WaitGroup::new(); // new counter, starts at 0
    wg.add(2); // expect two done() calls: one per say()

    let w = wg.clone(); // a second handle to the same counter, for the goroutine
    go!(move || say("world", w)); // start a goroutine; `move` gives it ownership of `w`
    say("hello", wg.clone()); // main runs say too, with another handle (about 500 ms)

    wg.wait(); // block until the counter is 0, i.e. both say() calls ended
}
