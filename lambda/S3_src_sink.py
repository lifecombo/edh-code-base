import boto3


class S3Manager:
    def __init__(self, s3_client=None):
        """
        Generic S3 manager.

        If s3_client is not provided, a default boto3 S3 client is created.
        """
        self.s3 = s3_client or boto3.client("s3")

    def read_object(self, bucket_name, key, decode_as="utf-8"):
        """
        Read an object from S3.

        Returns:
            bytes or str: object content.
        """
        response = self.s3.get_object(Bucket=bucket_name, Key=key)
        body = response["Body"].read()

        if decode_as is not None:
            return body.decode(decode_as)

        return body

    def write_object(self, bucket_name, key, content, encode_as="utf-8"):
        """
        Write content to an S3 object.

        Args:
            content: str or bytes
        """
        data = content
        if isinstance(content, str) and encode_as is not None:
            data = content.encode(encode_as)

        response = self.s3.put_object(Bucket=bucket_name, Key=key, Body=data)
        return response
