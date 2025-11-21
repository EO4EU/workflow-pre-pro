import os
import sys
import paramiko
from urllib.parse import urlparse

urls = [
    "sftp://safmil.ipma.pt/home/safpt/OperationalChain/LSASAF_Products/FRM/HDF5_LSASAF_MSG_FRM-F024_MSG-Disk_202505011200.bz2",
    "sftp://safmil.ipma.pt/home/safpt/OperationalChain/LSASAF_Products/FRM/HDF5_LSASAF_MSG_FRM-F048_MSG-Disk_202505011200.bz2",
    "sftp://safmil.ipma.pt/home/safpt/OperationalChain/LSASAF_Products/FRM/HDF5_LSASAF_MSG_FRM-F072_MSG-Disk_202505011200.bz2",
]


def download_file(url):
    # Get credentials and configuration from environment variables
    sftp_user = os.environ.get('EUMETSAT_SFTP_USER_DAILY')
    sftp_pass = os.environ.get('EUMETSAT_SFTP_PASS_DAILY')
    sftp_key = os.environ.get('EUMETSAT_SFTP_KEY_DAILY')
    sftp_key_pass = os.environ.get('EUMETSAT_SFTP_KEY_PASS_DAILY')

    if not sftp_user:
        print("Error: SFTP username not found in environment variables.")
        print("Please set EUMETSAT_SFTP_USER environment variable.")
        return False

    try:
        # Parse the URL
        parsed_url = urlparse(url)
        sftp_host = parsed_url.hostname
        sftp_port = parsed_url.port or 22  # Default SFTP port is 22
        remote_path = parsed_url.path
        filename = os.path.basename(remote_path)

        # Create SSH client
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

        # Connect to the SFTP server
        if sftp_key:
            # Use key-based authentication
            key = paramiko.RSAKey.from_private_key_file(sftp_key, password=sftp_key_pass)
            ssh.connect(sftp_host, port=sftp_port, username=sftp_user, pkey=key)
        elif sftp_pass:
            # Use password-based authentication
            ssh.connect(sftp_host, port=sftp_port, username=sftp_user, password=sftp_pass)
        else:
            print("Error: No authentication method provided.")
            print("Please set either EUMETSAT_SFTP_PASS or EUMETSAT_SFTP_KEY environment variable.")
            return False

        # Open SFTP session
        sftp = ssh.open_sftp()

        # Download the file
        sftp.get(remote_path, filename)

        # Close the connections
        sftp.close()
        ssh.close()

        print(f"File downloaded successfully: {filename}")
        return True
    except Exception as e:
        print(f"Error downloading file: {str(e)}")
        return False

if __name__ == "__main__":
    print(f"Downloading {len(urls)} files...")
    successful = 0
    failed = 0

    for url in urls:
        try:
            if download_file(url):
                successful += 1
            else:
                failed += 1
        except Exception as e:
            print(f"Error downloading {url}: {e}")
            failed += 1

    print(f"Download complete. {successful} files successful, {failed} files failed.")
