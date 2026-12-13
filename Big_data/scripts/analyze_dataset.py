
import pandas as pd

# Load the water quality dataset
df = pd.read_csv("data/water_potability.csv")
# 1. Dataset information
print("===== DATASET INFORMATION =====")
print("Number of rows:", df.shape[0])
print("Number of columns:", df.shape[1])

# 2. Column names
print("\n===== COLUMNS =====")
print(df.columns.tolist())

# 3. Data types
print("\n===== DATA TYPES =====")
print(df.dtypes)

# 4. Missing values
print("\n===== MISSING VALUES =====")
print(df.isnull().sum())

# 5. Duplicate rows
print("\n===== DUPLICATES =====")
print("Number of duplicates:", df.duplicated().sum())

# 6. Statistical description
print("\n===== STATISTICS =====")
print(df.describe())

# 7. Water potability distribution
print("\n===== POTABILITY DISTRIBUTION =====")
print(df["Potability"].value_counts())

# 8. Potability percentages
print("\n===== POTABILITY PERCENTAGES =====")
print(df["Potability"].value_counts(normalize=True) * 100)
