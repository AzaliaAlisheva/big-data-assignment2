#!/bin/bash
# Start ssh server
service ssh restart 2>/dev/null

# Starting the services
bash start-services.sh 2>/dev/null

if [ ! -f .venv.tar.gz ]; then
    echo ".venv.tar.gz not found. Creating virtual environment..."
    
    # Creating a virtual environment
    python3 -m venv .venv
    source .venv/bin/activate
    
    # Install any packages
    pip install -r requirements.txt  
    
    # Package the virtual env.
    venv-pack -o .venv.tar.gz
    
    echo "Virtual environment packaged successfully as .venv.tar.gz"
fi

# Collect data
bash prepare_data.sh

# Run the indexer
bash index.sh

# Run the ranker
bash search.sh "I love playing the guitar. I am the solo of my band."
