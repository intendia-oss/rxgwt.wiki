Welcome to the RxGWT wiki!

## How to start using RxJava in GWT?

You first need a project, yep! hehe you need code. Start learning a new tool like [RxJava](https://github.com/ReactiveX/RxJava), *Rx* from now on, that might be even considered a new parading ([functional reactive programming](https://www.youtube.com/watch?v=Dk8cR1Kxj0Y)) and trying to solve the implementing-an-app problem is probably a really bad starting point, too much complexity. Otherwise, what you *MUST* do is review you already written app and apply *Rx* to simplify, clarify and maybe to add some new feature that was too complex to implement before.

Then… **where can I apply Rx?**

Nice, *Rx* is like a supercharged-callback (worst explanation ever, but perfect to identify where to apply it). Then, anywhere than a callback is used is a place where you can apply *Rx*. Also, if you are just using the callback to do some direct action then applying *Rx* might not simplify or clarify anything. You need a second criteria, find **callbacks composition**. Ok, this second point is a bit more confusing, also *callback* composition is so complex that maybe you have avoided it without realizing it, so maybe you don't have many cases in your current codebase, at least not explicit written cases. For example, `btn.click + input.valueChange` events is a good place to combine events, but you usually avoid it accessing the `input.value` directly when the `btn.click` event is fired. Will see later how to create a stream that combines those event. Some common examples of event compositions are:
* get the last value change when the user clicks
* request data when the user click cancelling previous request
* refresh the table periodically using the last available data
* reveal a page when various asynchronous task completes
* combine various request into a unique response

The bottom line is **identify composition of callbacks in your code base** and migrate them to *Rx*.

The rest of this document I'll describe how to migrate specific cases to *Rx*. This might also help to identify those *callbacks* in your codebase.

## UI Events

## Requests

## Schedulers

## Other