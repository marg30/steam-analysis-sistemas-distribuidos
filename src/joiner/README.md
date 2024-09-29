# Joiner

The Joiner is a simple process that read games and reviews from an input queue, join them and send the result to an output queue.

## How to run

First, you need to build the image:

```bash
docker build -t joiner -f joiner.dockerfile --build-arg input_queue=games --build-arg output_queue=joined_games .
```
_The input and output queues are the names of the queues that the joiner will read and write. They can be defined as environment variables, `INPUT_QUEUE` and `OUTPUT_QUEUE`, respectively._

Then, you can run the container:

```bash
docker run -it --rm -e INPUT_QUEUE=games -e OUTPUT_QUEUE=joined_games joiner
```
