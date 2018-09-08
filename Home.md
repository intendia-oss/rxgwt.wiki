Welcome to the RxGWT wiki!

## How to start using RxJava in GWT?

You first need a project, yep! hehe you need code. Start learning a new tool like [RxJava](https://github.com/ReactiveX/RxJava), *Rx* from now on, that might be even considered a new parading ([functional reactive programming](https://www.youtube.com/watch?v=Dk8cR1Kxj0Y)) and trying to solve the implementing-an-app problem is probably a really bad starting point, too much complexity. Otherwise, what you *MUST* do is review you already written app and apply *Rx* to simplify, clarify and maybe to add some new feature that was too complex to implement before.

Then… **where can I apply Rx?**

Nice, *Rx* is like a supercharged-callback (worst explanation ever, but perfect to identify where to apply it). Then, wherever a callback is used you can apply *Rx* instead. Also, if you are just using the callback to do some direct action then applying *Rx* might not simplify or clarify anything. You need a second criteria, find **callbacks composition**. Ok, this second point is a bit more confusing, also *callback* composition is so complex that maybe you have avoided it without realizing it, so maybe you don't have many cases in your current codebase, at least not explicit written cases. For example, `btn.click + input.valueChange` is a common case of event composition, but you usually avoid it accessing the `input.value` directly when the `btn.click` event is fired, so the unique apparent event involved is `btn.click`. Some common examples of event compositions are:
* get the last value change when the user clicks
* request data when the user click cancelling previous request
* refresh the table periodically using the last available data
* reveal a page when various asynchronous task completes
* combine various request into a unique response

The bottom line is **identify the composition of callbacks in your code base** and migrate them to *Rx*.

The rest of this document I'll describe how to migrate specific cases to *Rx*. This might also help to identify those *callbacks* in your codebase.

## Callbacks

I start explaining how to map *raw* callbacks to *Rx* to also take advantage and explain the *Rx* equivalent types.

Callbacks can be categorized in
* called only once and has no value, we name it **Completable** type
* called one and only one time with a value of type `T`, we name it **Single** type
* called zero or many times with values of type `T`, we name it **Observable** type

Just one important note, **you cannot use `nulls` through `Rx`**, yep! this was an important change between `RxJava1` and `RxJava2` that should make or our code and the lib code better. There is another type called **Maybe** that you can use for example if you have a `Single` that might returns `null`. I'll skip it to try to be less verbose.

Also, there is another type called `Flowable`, but I think we can avoid it for now as it adds some complex concept (backpressure) that doesn't help right now.

### Completable
This kind of callbacks that are called always one and only once time without value looks like this…

    void fooCompletable(Runnable success) {…}
    fooCompletable(() -> console.log("success"));

And can be replaced by the `Rx`type `io.reactivex.Completable`.

    // Wrap it using…
    Completable fooCompletable = Completable.create(em -> fooCompletable(em::onComplete));

    // if the `fooCompletable` method is in your code, you can add or replace it with…
    Completable fooCompletable() { return Completable.create(em -> fooCompletable(em::onComplete)); }

    // and consume it with…
    fooCompletable.subscribe(() -> console.log("success"));

### Single 
This kind of callbacks that are called always one and only one time with a value of type `T` looks like this… 

    void fooResponse(Consumer<String> once) {…}
    fooResponse(n -> console.log("once " + n));

And can be replaced by the `Rx` type `io.reactivex.Single<T>`. This is a pretty common wrapper, you'll probably already realized, but this is equivalent to the JDK `CompletableFuture` or the JS `Promise`. Not exactly the same because `Rx` is not [opinionated](https://staltz.com/promises-are-not-neutral-enough.html), but we leave that for later. Wrap it using:

    // Wrap it using…
    Single<String> fooResponse = Single.create(em -> fooResponse(em::onSuccess));

    // if the `fooResponse` method is in your code, you can add or replace it with…
    Single<String> fooResponse() { return Single.create(em -> fooResponse(em::onSuccess)); }

    // and consume it with…
    fooResponse.subscribe(n -> console.log("once " + n));

### Observable
This kind of callbacks that are called zero or many time with values of type `T` looks like this…

    RegistrationHandler fooListener(Consumer<String> each) {…}
    RegistrationHandler subscription = fooStream(n -> console.log("each " + n));

And can be replaced by the `Rx` type `io.reactivex.Observable<T>`. This is the most important type, this will wrap a stream of events which is where `Rx` shine! composing stream of events. Note that now we have added the registration handler, actually, the previous types also support it but are less important because it unsubscribed anyway as soon as it completes. But in this case, it can live forever so the subscription lifecycle is very important.

    // Wrap it using…
    Observable<String> fooListener = Observable.create(em -> em.setCancellable(fooListener(em::onNext)::remove));

    // if the `fooListener` method is in your code, you can add or replace it with…
    static Observable<String> fooListener() {
        return Observable.create(em -> em.setCancellable(fooListener(em::onNext)::remove));
    }

    // and consume it with…
    Disposable subscription = fooListener.subscribe(n -> console.log("each " + n));

## UI Events

This project adds a lot of helpers to create streams of UI events divided by modules.

## Requests

## Schedulers

## Other