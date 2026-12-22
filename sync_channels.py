import json
import os
import logging
from dotenv import load_dotenv
from sxm import SXMClient

# Setup logging for cron visibility
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("ZMC-Sync")

def main():
    load_dotenv()
    username = os.getenv("SXM_USER")
    password = os.getenv("SXM_PASS")
    output_file = os.getenv("CHANNELS_FILE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "channels.json"))

    if not username or not password:
        logger.error("Credentials missing from .env file.")
        return

    try:
        logger.info("Connecting to SiriusXM...")
        with SXMClient(username, password) as sxm:
            channels = list(sxm.channels.values())
            # Sort by channel number for logical dropdowns
            channels.sort(key=lambda x: int(getattr(x, 'channel_number', 9999)))

            output = []
            for c in channels:
                genre = getattr(c, 'genre', None) or "Unknown"

                output.append({
                    "num": getattr(c, 'channel_number', 'N/A'),
                    "id": c.id,
                    "name": c.name,
                    "genre": genre
                })

            with open(output_file, "w") as f:
                json.dump(output, f, indent=4)
            
            logger.info(f"Successfully synced {len(output)} channels to {output_file}")

    except Exception as e:
        logger.error(f"Sync failed: {str(e)}")

if __name__ == "__main__":
    main()