import kagglehub
import os

path = kagglehub.dataset_download("mehmetisik/amazon-review")

print("Path to dataset files:", path)
print("Files found:")

for root, dirs, files in os.walk(path):
    for file in files:
        print(os.path.join(root, file))
