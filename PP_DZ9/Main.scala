trait Promise[T] {
    def get(): T
    def complete(value: T): Unit
    def toFuture(): Future[T]
}

trait Future[T] {
    def await(): T
    def isComplete(): Boolean
}

class PromiseImpl[T] extends Promise[T] {
    private var result: Option[T] = None

    def get(): T = this.synchronized {
        while (result.isEmpty) {
            this.wait()
        }

        result.get
    }

    def complete(value: T): Unit = this.synchronized {
        if (result.isEmpty) {
            result = Some(value)
            this.notifyAll()
        }
    }

    def isComplete(): Boolean = this.synchronized {
        result.isDefined
    }

    def toFuture(): Future[T] = {
        val promise = this

        new Future[T] {
            def await(): T = promise.get()

            def isComplete(): Boolean =
                promise.isComplete()
        }
    }
}

object Future {
    def apply[T](calculate: () => T): Future[T] = {
        val promise = new PromiseImpl[T]

        val thread = new Thread(() => {
            promise.complete(calculate())
        })

        thread.start()

        promise.toFuture()
    }
}

object Main {
    def main(args: Array[String]): Unit = {
        val future = Future(() => {
            Thread.sleep(2000)
            42
        })

        println(future.isComplete())
        println(future.await())
        println(future.isComplete())
    }
}