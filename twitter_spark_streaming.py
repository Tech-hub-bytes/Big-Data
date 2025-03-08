import tweepy
from pyspark.sql import SparkSession
from pyspark.streaming import StreamingContext
from pyspark import SparkContext

# Twitter API credentials
API_KEY = "S8aiqtv4YbBs4VF7MHTiMdBAx"
API_SECRET = "iwmZR9FFDv9C9zuqHka3Uof2SWUlXoOWjqbyNG7nXocKVZcWYe"
ACCESS_TOKEN = "1878121632323047424-TO8iWTjsf4qcIHQv5aEqi2nR9LaR42"
ACCESS_TOKEN_SECRET = "KyZ1cKE6FBhuHT2JnnzeOYc94fHTxF4wwv1Ezee0b2VZN"

# Set up Tweepy StreamListener for API v1.1
class TwitterStreamListener(tweepy.StreamListener):
    def __init__(self, spark_stream_queue):
        super().__init__()
        self.spark_stream_queue = spark_stream_queue

    def on_status(self, status):
        # Append the tweet text to the Spark queue
        self.spark_stream_queue.append(status.text)
        print(f"New Tweet: {status.text}")

    def on_error(self, status_code):
        print(f"Error: {status_code}")
        if status_code == 420:  # Rate limiting
            return False

# Set up Spark Streaming
def setup_spark_streaming():
    sc = SparkContext.getOrCreate()
    ssc = StreamingContext(sc, batchDuration=10)  # Process data every 10 seconds

    # Queue to hold incoming tweets
    stream_queue = []

    # Create a DStream from the queue
    rdd_queue = [ssc.sparkContext.parallelize(stream_queue)]
    tweet_stream = ssc.queueStream(rdd_queue)

    # Print the tweets received
    tweet_stream.foreachRDD(lambda rdd: print(rdd.collect()))

    return ssc, stream_queue

if __name__ == "__main__":
    # Set up Spark Streaming
    ssc, stream_queue = setup_spark_streaming()

    # Set up Tweepy API v1.1 Authentication
    auth = tweepy.OAuthHandler(API_KEY, API_SECRET)
    auth.set_access_token(ACCESS_TOKEN, ACCESS_TOKEN_SECRET)
    api = tweepy.API(auth)

    # Create and start the Twitter StreamListener
    stream_listener = TwitterStreamListener(stream_queue)
    stream = tweepy.Stream(auth=api.auth, listener=stream_listener)

    # Filter for tweets containing "python"
    stream.filter(track=["python"], is_async=True)

    # Start Spark Streaming
    ssc.start()
    ssc.awaitTermination()
