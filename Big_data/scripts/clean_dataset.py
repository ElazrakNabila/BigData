
import pandas as pd

# Load original dataset
df = pd.read_csv("data/water_potability.csv")
print("Missing values before cleaning:")
print(df.isnull().sum())

# Replace missing values with the median
columns_to_clean = ["ph", "Sulfate", "Trihalomethanes"]

for column in columns_to_clean:
    df[column] = df[column].fillna(df[column].median())

# Save cleaned dataset
df.to_csv("data/water_potability_clean.csv", index=False)
print("\nMissing values after cleaning:")
print(df.isnull().sum())

print("\nCleaned dataset saved successfully!")
print("Dataset shape:", df.shape)
