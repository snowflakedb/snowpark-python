#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

import json
import pytest
from snowflake.snowpark.functions import ai_complete, ai_extract, col, lit, to_file
from snowflake.snowpark.types import StringType
from tests.utils import RUNNING_ON_JENKINS, TestFiles, Utils
from snowflake.snowpark.exceptions import SnowparkSQLException

pytestmark = [
    pytest.mark.skipif(
        "config.getoption('local_testing_mode', default=False)",
        reason="AI functions are not yet supported in local testing mode.",
    ),
]


def test_dataframe_ai_complete_with_named_placeholders(session):
    """Test DataFrame.ai.complete with named placeholders."""
    # Create a DataFrame with review data
    df = session.create_dataframe(
        [
            ["Great product, highly recommend!", 5, "electronics"],
            ["Poor quality, very disappointed", 1, "clothing"],
            ["Average product, nothing special", 3, "books"],
        ],
        schema=["review", "rating", "category"],
    )

    # Use DataFrame.ai.complete with named placeholders
    result_df = df.ai.complete(
        prompt="Analyze this {category} product review: '{review}' with rating {rating}/5. What is the sentiment?",
        input_columns={
            "review": col("review"),
            # Docs allow NUMBER prompt args; runtime currently rejects them with
            # "unsupported argument type". Cast until the server-side bug is fixed.
            "rating": col("rating").cast(StringType()),
            "category": col("category"),
        },
        output_column="sentiment_analysis",
        model="llama3.1-8b",
    )

    # Check schema
    assert result_df.columns == ["REVIEW", "RATING", "CATEGORY", "SENTIMENT_ANALYSIS"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 3

    for row in results:
        assert row["SENTIMENT_ANALYSIS"] is not None
        assert len(row["SENTIMENT_ANALYSIS"]) > 0


def test_dataframe_ai_complete_with_positional_placeholders(session):
    """Test DataFrame.ai.complete with positional placeholders."""
    # Create a DataFrame
    df = session.create_dataframe(
        [
            ["Python", "programming"],
            ["SQL", "database"],
            ["Machine Learning", "AI"],
        ],
        schema=["topic", "category"],
    )

    # Use DataFrame.ai.complete with positional placeholders
    result_df = df.ai.complete(
        prompt="Define {0} in the context of {1} in one sentence.",
        input_columns=[col("topic"), col("category")],
        output_column="definition",
        model="claude-sonnet-4-5",
    )

    # Check schema
    assert result_df.columns == ["TOPIC", "CATEGORY", "DEFINITION"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 3

    for row in results:
        assert row["DEFINITION"] is not None
        assert len(row["DEFINITION"]) > 10


def test_dataframe_ai_complete_default_output_column(session):
    """Test DataFrame.ai.complete with default output column name."""
    df = session.create_dataframe(
        [["What is 2+2?"], ["What is the capital of France?"]], schema=["question"]
    )

    # Don't specify output_column, should use default
    result_df = df.ai.complete(
        prompt="Answer the question",
        input_columns=[col("question")],
        model="llama3.1-8b",
        model_parameters={
            "temperature": 0.8,
            "top_p": 0.95,
            "max_tokens": 100,
            "guardrails": False,
        },
    )

    # Check that default column name is used
    assert "AI_COMPLETE_OUTPUT" in result_df.schema.names

    results = result_df.collect()
    assert len(results) == 2
    for row in results:
        assert row["AI_COMPLETE_OUTPUT"] is not None


def test_dataframe_ai_complete_error_handling(session):
    """Test error handling in DataFrame.ai.complete."""

    # Test missing model parameter
    df = session.create_dataframe([["test"]], schema=["text"])
    with pytest.raises(
        TypeError, match="missing 1 required positional argument: 'model'"
    ):
        df.ai.complete(
            prompt="Test {text}",
            input_columns={"text": col("text")},
            # model parameter missing
        )

    # Test invalid input_columns type
    with pytest.raises(
        TypeError, match="input_columns must be a list of Columns or a dict"
    ):
        df.ai.complete(
            prompt="Test",
            input_columns="invalid",  # Should be list or dict
            model="llama3.1-8b",
        )


def test_dataframe_ai_filter_simple_text(session):
    """Test DataFrame.ai.filter with simple text predicate."""
    # Create a DataFrame with sentiment data
    df = session.create_dataframe(
        [
            ["This is amazing!"],
            ["This is terrible!"],
            ["This is okay."],
            ["I love this product!"],
            ["I hate this service."],
        ],
        schema=["review"],
    )

    # Filter for positive reviews
    positive_df = df.ai.filter(
        "Is this review positive?", input_columns=[col("review")]
    )

    # Check that we get some results (should be the positive ones)
    results = positive_df.collect()
    assert len(results) >= 1  # At least some positive reviews should be found
    assert len(results) <= 5  # Not more than the original count

    # Verify the filtered results contain positive sentiment words
    positive_reviews = [row["REVIEW"] for row in results]
    positive_indicators = ["amazing", "love"]
    assert any(
        any(indicator in review.lower() for indicator in positive_indicators)
        for review in positive_reviews
    )


def test_dataframe_ai_filter_with_named_placeholders(session):
    """Test DataFrame.ai.filter with named placeholders."""
    # Create a DataFrame with country and continent data
    df = session.create_dataframe(
        [
            ["Switzerland", "Europe"],
            ["Korea", "Asia"],
            ["Brazil", "South America"],
            ["Germany", "Europe"],
            ["Japan", "Asia"],
        ],
        schema=["country", "continent"],
    )

    # Filter for European countries
    european_df = df.ai.filter(
        "Is {country} located in {continent} and specifically in Europe?",
        input_columns={"country": col("country"), "continent": col("continent")},
    )

    # Check results
    results = european_df.collect()
    assert len(results) >= 1  # Should find at least one European country

    # Verify the results are European countries
    countries = [row["COUNTRY"] for row in results]
    european_countries = ["Switzerland", "Germany"]
    assert any(country in european_countries for country in countries)


def test_dataframe_ai_filter_with_positional_placeholders(session):
    """Test DataFrame.ai.filter with positional placeholders."""
    # Create a DataFrame with programming languages and their types
    df = session.create_dataframe(
        [
            ["Python", "programming"],
            ["SQL", "database"],
            ["HTML", "markup"],
            ["JavaScript", "programming"],
            ["CSS", "styling"],
        ],
        schema=["language", "type"],
    )

    # Filter for programming languages
    programming_df = df.ai.filter(
        "Is {0} primarily used for {1} and is it a programming language?",
        input_columns=[col("language"), col("type")],
    )

    # Check results
    results = programming_df.collect()
    assert len(results) >= 1  # Should find at least one programming language

    # Verify the results contain programming languages
    languages = [row["LANGUAGE"] for row in results]
    programming_languages = ["Python", "JavaScript"]
    assert any(lang in programming_languages for lang in languages)


def test_dataframe_ai_filter_error_handling(session):
    """Test error handling in DataFrame.ai.filter."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid input_columns type
    with pytest.raises(
        TypeError, match="input_columns must be a list of Columns or a dict"
    ):
        df.ai.filter(
            "Test predicate",
            input_columns="invalid",  # Should be list or dict
        )


def test_dataframe_ai_agg_basic(session):
    """Test DataFrame.ai.agg with basic usage."""
    # Create a DataFrame with review data
    df = session.create_dataframe(
        [
            ["Excellent product, highly recommend!"],
            ["Great quality and fast shipping"],
            ["Average product, nothing special"],
            ["Poor quality, very disappointed"],
            ["Amazing value for money"],
        ],
        schema=["review"],
    )

    summary_df = df.ai.agg(
        task_description="Summarize these product reviews for a blog post targeting consumers",
        input_column=col("review"),
        output_column="summary",
    )

    # Verify results
    results = summary_df.collect()
    assert len(results) == 1  # Should be a single aggregated row
    assert results[0]["SUMMARY"] is not None
    assert len(results[0]["SUMMARY"]) > 10  # Should have meaningful content

    summary_df = df.ai.agg(
        task_description="Summarize these product reviews for a blog post targeting consumers",
        input_column=col("review"),
    )

    # Verify results
    results = summary_df.collect()
    assert len(results) == 1  # Should be a single aggregated row
    assert results[0]["AI_AGG_OUTPUT"] is not None
    assert len(results[0]["AI_AGG_OUTPUT"]) > 10  # Should have meaningful content


def test_dataframe_ai_agg_error_handling(session):
    """Test error handling in DataFrame.ai.agg."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid input_column type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.agg(
            task_description="Summarize the text",
            input_column=123,  # Invalid type
        )

    # Test invalid column name
    with pytest.raises(SnowparkSQLException, match="invalid identifier 'INVALID'"):
        df.ai.agg(
            task_description="Summarize the text",
            input_column=col("invalid"),  # Invalid column name
        ).collect()


def test_grouped_dataframe_ai_agg(session):
    """Comprehensive test for GroupedDataFrame.ai_agg with various grouping scenarios and chained operations."""

    # Create a single DataFrame with product reviews that can be grouped in multiple ways
    df = session.create_dataframe(
        [
            ["electronics", "high", 4.5, "Excellent product, highly recommend!"],
            ["electronics", "high", 4.8, "Outstanding quality and performance"],
            ["electronics", "low", 2.5, "Not worth the price, disappointed"],
            ["electronics", "low", 2.2, "Broke after a week, poor quality"],
            ["clothing", "high", 4.2, "Perfect fit and great material"],
            ["clothing", "high", 4.6, "Beautiful design, love it!"],
            ["clothing", "low", 2.8, "Poor quality fabric, not as described"],
            ["clothing", "low", 2.1, "Color faded quickly, sizing issues"],
            ["books", "high", 4.9, "Fantastic read, couldn't put it down!"],
            ["books", "high", 4.7, "Well written and engaging"],
            ["toys", "low", 1.5, "Poor quality, broke quickly"],
            ["toys", "low", 1.8, "Not safe for children, avoid"],
        ],
        schema=["category", "quality_level", "rating", "review"],
    )

    # Test 1: Group by empty list (aggregate entire DataFrame)
    global_summary_df = df.group_by().ai_agg(
        "review",
        task_description="Create an overall summary of all customer reviews",
    )

    count = global_summary_df.count()
    assert count == 1  # Single row for global aggregation

    # Test 2: Group by single column with string expr
    category_summary_df = (
        df.group_by("category")
        .ai_agg(
            "review",
            task_description="Summarize product reviews for a blog post",
        )
        .filter(col("CATEGORY") != "toys")  # Chain filter operation
        .sort(col("CATEGORY").asc())  # Chain sort operation
    )

    category_results = category_summary_df.collect()
    assert len(category_results) == 3  # 3 categories after filtering out toys
    categories = [row["CATEGORY"] for row in category_results]
    assert categories == ["books", "clothing", "electronics"]  # Alphabetically sorted

    # Verify each category has a summary
    for row in category_results:
        summary_cols = [c for c in row.as_dict().keys() if c != "CATEGORY"]
        assert len(summary_cols) == 1
        assert row[summary_cols[0]] is not None
        assert len(row[summary_cols[0]]) > 10

    # Test 3: Group by single column with Column object and select operation
    quality_summary_df = (
        df.group_by("quality_level")
        .ai_agg(
            col("review"),  # Using Column object
            task_description="Extract key insights from customer feedback",
        )
        .select("QUALITY_LEVEL")  # Chain select to keep only grouping column
    )

    quality_results = quality_summary_df.collect()
    assert len(quality_results) == 2  # Two quality levels: high and low
    assert all(
        len(row.as_dict()) == 1 for row in quality_results
    )  # Only QUALITY_LEVEL column
    quality_levels = {row["QUALITY_LEVEL"] for row in quality_results}
    assert quality_levels == {"high", "low"}

    # Test 4: Group by multiple columns with filtering and limit
    multi_group_df = (
        df.group_by(["category", "quality_level"])
        .ai_agg(
            col("review"),
            task_description="Summarize reviews highlighting common themes",
        )
        .filter(col("QUALITY_LEVEL") == "high")  # Only high quality items
        .sort(col("CATEGORY").desc())  # Sort by category descending
        .limit(2)  # Limit to top 2 results
    )

    multi_results = multi_group_df.collect()
    assert len(multi_results) == 2  # Limited to 2 results

    # Verify the results are high quality and sorted correctly
    for row in multi_results:
        assert row["QUALITY_LEVEL"] == "high"

    # First result should be from toys or electronics (descending order)
    first_category = multi_results[0]["CATEGORY"]
    assert first_category in ["toys", "electronics", "clothing", "books"]

    # Test 5: Complex chaining with rename and additional filter
    complex_chain_df = (
        df.filter(col("rating") > 2.0)  # Pre-filter low ratings
        .group_by("category")
        .ai_agg(
            "review",
            task_description="Brief summary of positive reviews",
        )
        .filter(
            col("CATEGORY").isin(["electronics", "books"])
        )  # Keep only specific categories
        .with_column_renamed("CATEGORY", "PRODUCT_TYPE")  # Rename column
        .sort("PRODUCT_TYPE")
    )

    complex_results = complex_chain_df.collect()
    assert len(complex_results) == 2  # Only electronics and books
    assert "PRODUCT_TYPE" in complex_results[0].as_dict()
    assert "CATEGORY" not in complex_results[0].as_dict()

    product_types = [row["PRODUCT_TYPE"] for row in complex_results]
    assert product_types == ["books", "electronics"]  # Sorted alphabetically


def test_dataframe_ai_classify_basic(session):
    """Test DataFrame.ai.classify with basic usage."""
    # Create a DataFrame with text data
    df = session.create_dataframe(
        [
            ["I love hiking in the mountains"],
            ["My favorite dish is pasta carbonara"],
            ["Just finished reading a great book"],
            ["Learning to cook Italian cuisine"],
        ],
        schema=["text"],
    )

    # Use DataFrame.ai.classify with list of categories
    result_df = df.ai.classify(
        input_column="text",
        categories=["hiking", "cooking", "reading"],
        output_column="category",
    )

    # Check schema
    assert result_df.columns == ["TEXT", "CATEGORY"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 4

    # Verify some expected classifications
    text_to_category = {
        row["TEXT"]: json.loads(row["CATEGORY"])["labels"][0] for row in results
    }

    # These should be fairly obvious classifications
    assert text_to_category["My favorite dish is pasta carbonara"] == "cooking"
    assert text_to_category["Just finished reading a great book"] == "reading"
    assert text_to_category["I love hiking in the mountains"] == "hiking"


def test_dataframe_ai_classify_multi_label(session):
    """Test DataFrame.ai.classify with multi-label classification."""
    # Create a DataFrame with text that may belong to multiple categories
    df = session.create_dataframe(
        [
            ["I enjoy traveling and trying local cuisines"],
            ["Reading books while on a flight to Paris"],
            ["Cooking recipes from different countries I've visited"],
            ["Training for a marathon while exploring new cities"],
        ],
        schema=["text"],
    )
    df = df.with_column(
        "categories", lit(["travel", "cooking", "reading", "sports", "education"])
    )

    # Use multi-label classification with task description
    result_df = df.ai.classify(
        input_column=col("text"),
        categories=col("categories"),
        output_column="topics",
        task_description="Identify all topics mentioned in the text",
        output_mode="multi",
    )

    # Check schema
    assert result_df.columns == ["TEXT", "CATEGORIES", "TOPICS"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 4

    # First text mentions both travel and cooking
    first_labels = json.loads(results[0]["TOPICS"])["labels"]
    assert "travel" in first_labels or "cooking" in first_labels
    # At least one row should have multiple labels
    assert any(len(json.loads(row["TOPICS"])["labels"]) > 1 for row in results)


def test_dataframe_ai_classify_with_examples(session):
    """Test DataFrame.ai.classify with few-shot examples."""
    # Create a DataFrame with ambiguous text
    df = session.create_dataframe(
        [
            ["The service was outstanding"],
            ["The product broke after one day"],
            ["Average experience, nothing special"],
            ["Exceeded all my expectations"],
        ],
        schema=["feedback"],
    )

    # Use classification with examples for better accuracy
    result_df = df.ai.classify(
        input_column="feedback",
        categories=["positive", "negative", "neutral"],
        output_column="sentiment",
        task_description="Classify customer feedback sentiment",
        examples=[
            {
                "input": "This is the best product ever",
                "labels": ["positive"],
                "explanation": "The feedback expresses strong satisfaction",
            },
            {
                "input": "Terrible quality, want my money back",
                "labels": ["negative"],
                "explanation": "The feedback expresses dissatisfaction and complaint",
            },
            {
                "input": "It is okay, not great but not bad",
                "labels": ["neutral"],
                "explanation": "The feedback shows neither strong positive nor negative sentiment",
            },
        ],
    )

    # Check schema
    assert result_df.columns == ["FEEDBACK", "SENTIMENT"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 4

    # Check sentiment classifications
    feedback_to_sentiment = {
        row["FEEDBACK"]: json.loads(row["SENTIMENT"])["labels"][0] for row in results
    }

    assert feedback_to_sentiment["The service was outstanding"] == "positive"
    assert feedback_to_sentiment["The product broke after one day"] == "negative"
    assert feedback_to_sentiment["Average experience, nothing special"] == "neutral"
    assert feedback_to_sentiment["Exceeded all my expectations"] == "positive"


def test_dataframe_ai_classify_default_output_column(session):
    """Test DataFrame.ai.classify with default output column name."""
    df = session.create_dataframe([["apple"], ["carrot"], ["chicken"]], schema=["item"])

    # Don't specify output_column, should use default
    result_df = df.ai.classify(
        input_column="item",
        categories=["fruit", "vegetable", "meat", "dairy"],
    )

    # Check that default column name is used
    assert "AI_CLASSIFY_OUTPUT" in result_df.columns


def test_dataframe_ai_similarity_basic(session):
    """Test DataFrame.ai.similarity with basic text similarity."""
    # Create a DataFrame with text pairs
    df = session.create_dataframe(
        [
            ["I love programming", "I enjoy coding"],
            ["The weather is nice today", "It's a beautiful day"],
            ["Python is great", "Python is awesome"],
            ["Cats are cute", "Dogs are loyal"],
        ],
        schema=["text1", "text2"],
    )

    # Use DataFrame.ai.similarity with string column names
    result_df = df.ai.similarity(
        input1="text1",
        input2="text2",
        output_column="similarity_score",
    )

    # Check schema
    assert result_df.columns == ["TEXT1", "TEXT2", "SIMILARITY_SCORE"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 4

    # Verify similarity scores are in range
    for row in results:
        score = row["SIMILARITY_SCORE"]
        assert score is not None
        assert -1 <= score <= 1

    # Verify relative similarities make sense
    # "I love programming" and "I enjoy coding" should be more similar
    # than "Cats are cute" and "Dogs are loyal"
    programming_similarity = results[0]["SIMILARITY_SCORE"]
    python_similarity = results[2]["SIMILARITY_SCORE"]
    pets_similarity = results[3]["SIMILARITY_SCORE"]

    # Python statements should be very similar
    assert python_similarity > 0.7
    # Programming statements should be somewhat similar
    assert programming_similarity > 0.4
    # Pets statements are less similar (different animals)
    assert pets_similarity < programming_similarity


def test_dataframe_ai_similarity_default_output_column(session):
    """Test DataFrame.ai.similarity with default output column name."""
    df = session.create_dataframe(
        [["apple", "orange"], ["car", "vehicle"]], schema=["word1", "word2"]
    )

    # Don't specify output_column, should use default
    result_df = df.ai.similarity(
        input1="word1",
        input2="word2",
    )

    # Check that default column name is used
    assert "AI_SIMILARITY_OUTPUT" in result_df.columns

    results = result_df.collect()
    assert len(results) == 2
    for row in results:
        assert row["AI_SIMILARITY_OUTPUT"] is not None


def test_dataframe_ai_similarity_with_custom_model(session):
    """Test DataFrame.ai.similarity with custom embedding model."""
    # Create a DataFrame with multilingual text
    df = session.create_dataframe(
        [
            ["Hello world", "Hola mundo"],  # English and Spanish
            ["Good morning", "Guten Morgen"],  # English and German
            ["Thank you", "Merci"],  # English and French
        ],
        schema=["english", "other_language"],
    )

    # Use multilingual model for better cross-lingual similarity
    result_df = df.ai.similarity(
        input1=col("english"),
        input2=col("other_language"),
        output_column="cross_lingual_similarity",
        model="multilingual-e5-large",
    )

    # Check schema
    assert result_df.columns == [
        "ENGLISH",
        "OTHER_LANGUAGE",
        "CROSS_LINGUAL_SIMILARITY",
    ]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 3

    # With multilingual model, translations should have high similarity
    for row in results:
        # Translations should have moderate to high similarity with multilingual model
        assert row["CROSS_LINGUAL_SIMILARITY"] > 0.3


def test_dataframe_ai_similarity_error_handling(session):
    """Test error handling in DataFrame.ai.similarity."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid input type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.similarity(
            input1=123,  # Invalid type
            input2="text",
        )

    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.similarity(
            input1="text",
            input2=[col("text")],  # Invalid type (list)
        )

    # Test invalid column name
    with pytest.raises(SnowparkSQLException, match="invalid identifier"):
        df.ai.similarity(
            input1="text",
            input2="nonexistent_column",
        ).collect()


def test_dataframe_ai_similarity_with_nulls(session):
    """Test DataFrame.ai.similarity behavior with NULL values."""
    # Create a DataFrame with some NULL values
    df = session.create_dataframe(
        [
            ["Hello", "World"],
            [None, "Test"],
            ["Test", None],
            ["Snowflake", "Database"],
        ],
        schema=["col1", "col2"],
    )

    result_df = df.ai.similarity(
        input1="col1",
        input2="col2",
        output_column="similarity",
    )

    results = result_df.collect()
    assert len(results) == 4

    # Rows with NULLs should return NULL similarity scores
    assert results[1]["SIMILARITY"] is None  # First column is NULL
    assert results[2]["SIMILARITY"] is None  # Second column is NULL

    # Rows without NULLs should have valid scores
    assert results[0]["SIMILARITY"] is not None
    assert results[3]["SIMILARITY"] is not None


def test_dataframe_ai_sentiment_basic(session):
    """Test DataFrame.ai.sentiment with basic usage."""
    # Create a DataFrame with review data
    df = session.create_dataframe(
        [
            ["The movie had amazing visual effects but the plot was terrible."],
            ["The food was delicious but the service was slow."],
            ["Everything about this experience was perfect!"],
            ["This product is okay, nothing special."],
        ],
        schema=["review"],
    )

    # Test overall sentiment analysis
    result_df = df.ai.sentiment(
        input_column="review",
        output_column="sentiment",
    )

    # Check schema
    assert result_df.columns == ["REVIEW", "SENTIMENT"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 4

    # Parse sentiment results
    for row in results:
        sentiment_data = json.loads(row["SENTIMENT"])
        assert "categories" in sentiment_data
        assert len(sentiment_data["categories"]) >= 1

        # Find overall sentiment
        overall = [c for c in sentiment_data["categories"] if c["name"] == "overall"][0]
        assert overall["sentiment"] in [
            "positive",
            "negative",
            "neutral",
            "mixed",
            "unknown",
        ]

    # Third review should be positive
    third_sentiment = json.loads(results[2]["SENTIMENT"])["categories"][0]
    assert third_sentiment["name"] == "overall"
    assert third_sentiment["sentiment"] == "positive"


def test_dataframe_ai_sentiment_with_categories(session):
    """Test DataFrame.ai.sentiment with specific categories."""
    # Create a DataFrame with hotel reviews
    df = session.create_dataframe(
        [
            [
                "The hotel room was spacious and clean, but the wifi was terrible and the breakfast was mediocre."
            ],
            ["Great location and friendly staff, though the parking was expensive."],
            ["Room was dirty, staff was rude, but the location was perfect."],
        ],
        schema=["review"],
    )

    # Test sentiment with specific categories
    result_df = df.ai.sentiment(
        input_column=col("review"),
        categories=["room", "wifi", "breakfast", "location", "staff", "parking"],
        output_column="detailed_sentiment",
    )

    # Check schema
    assert result_df.columns == ["REVIEW", "DETAILED_SENTIMENT"]

    # Collect and verify results
    results = result_df.collect()
    assert len(results) == 3

    # Check first review sentiments
    first_sentiment = json.loads(results[0]["DETAILED_SENTIMENT"])
    categories = first_sentiment["categories"]

    # Should have overall plus the specified categories
    assert len(categories) > 1

    category_names = [c["name"] for c in categories]
    assert "overall" in category_names
    assert "room" in category_names
    assert "wifi" in category_names

    # Room should be positive (spacious and clean)
    room_sentiment = [c for c in categories if c["name"] == "room"][0]
    assert room_sentiment["sentiment"] in ["positive", "neutral"]

    # Wifi should be negative (terrible)
    wifi_sentiment = [c for c in categories if c["name"] == "wifi"][0]
    assert wifi_sentiment["sentiment"] == "negative"


def test_dataframe_ai_sentiment_default_output_column(session):
    """Test DataFrame.ai.sentiment with default output column name."""
    df = session.create_dataframe(
        [["Great product!"], ["Terrible experience"]], schema=["feedback"]
    )

    # Don't specify output_column, should use default
    result_df = df.ai.sentiment(input_column="feedback")

    # Check that default column name is used
    assert "AI_SENTIMENT_OUTPUT" in result_df.columns

    results = result_df.collect(_emit_ast=False)
    assert len(results) == 2
    for row in results:
        assert row["AI_SENTIMENT_OUTPUT"] is not None


def test_dataframe_ai_sentiment_error_handling(session):
    """Test error handling in DataFrame.ai.sentiment."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid input_column type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.sentiment(
            input_column=123,  # Invalid type
        )


def test_dataframe_ai_embed_text(session):
    """Test DataFrame.ai.embed with text embeddings."""
    # Create a DataFrame with text data
    df = session.create_dataframe(
        [
            ["Machine learning is fascinating"],
            ["Snowflake provides cloud data platform"],
            ["Python is a versatile programming language"],
        ],
        schema=["text"],
    )

    # Generate text embeddings
    result_df = df.ai.embed(
        input_column="text",
        model="snowflake-arctic-embed-l-v2.0",
        output_column="text_vector",
    )

    # Check schema
    assert result_df.columns == ["TEXT", "TEXT_VECTOR"]

    # Collect and verify results
    results = result_df.collect(_emit_ast=False)
    assert len(results) == 3

    # Verify embeddings are generated
    for row in results:
        assert row["TEXT_VECTOR"] is not None
        assert len(row["TEXT_VECTOR"]) > 0


def test_dataframe_ai_embed_multilingual(session):
    """Test DataFrame.ai.embed with multilingual text."""
    # Create a DataFrame with multilingual greetings
    df = session.create_dataframe(
        [
            ["Hello world"],
            ["Bonjour le monde"],
            ["Hola mundo"],
            ["你好世界"],
        ],
        schema=["greeting"],
    )

    # Generate embeddings with multilingual model
    result_df = df.ai.embed(
        input_column=col("greeting"),
        model="multilingual-e5-large",
        output_column="multilingual_vector",
    )

    # Check schema
    assert result_df.columns == ["GREETING", "MULTILINGUAL_VECTOR"]

    # Collect and verify results
    results = result_df.collect(_emit_ast=False)
    assert len(results) == 4

    # All greetings should have embeddings
    for row in results:
        assert row["MULTILINGUAL_VECTOR"] is not None
        assert len(row["MULTILINGUAL_VECTOR"]) > 0


def test_dataframe_ai_embed_default_output_column(session):
    """Test DataFrame.ai.embed with default output column name."""
    df = session.create_dataframe([["Sample text"]], schema=["content"])

    # Don't specify output_column, should use default
    result_df = df.ai.embed(
        input_column="content", model="snowflake-arctic-embed-l-v2.0"
    )

    # Check that default column name is used
    assert "AI_EMBED_OUTPUT" in result_df.columns

    results = result_df.collect(_emit_ast=False)
    assert len(results) == 1
    assert results[0]["AI_EMBED_OUTPUT"] is not None


def test_dataframe_ai_embed_error_handling(session):
    """Test error handling in DataFrame.ai.embed."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid input_column type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.embed(
            input_column=123, model="snowflake-arctic-embed-l-v2.0"  # Invalid type
        )


def test_dataframe_ai_summarize_agg_basic(session):
    """Test DataFrame.ai.summarize_agg with basic usage."""
    # Create a DataFrame with review data
    df = session.create_dataframe(
        [
            ["The product quality is excellent and shipping was fast."],
            ["Great value for money, highly recommend!"],
            ["Customer service was very helpful and responsive."],
            ["The packaging could be better, but the product itself is good."],
            ["Easy to use and works as advertised."],
        ],
        schema=["review"],
    )

    # Summarize the reviews
    summary_df = df.ai.summarize_agg(
        input_column="review",
        output_column="reviews_summary",
    )

    # Check schema and results
    assert summary_df.columns == ["REVIEWS_SUMMARY"]
    assert summary_df.count() == 1

    results = summary_df.collect()
    assert len(results) == 1
    assert results[0]["REVIEWS_SUMMARY"] is not None
    assert len(results[0]["REVIEWS_SUMMARY"]) > 10  # Should have meaningful content


def test_dataframe_ai_summarize_agg_default_output_column(session):
    """Test DataFrame.ai.summarize_agg with default output column name."""
    df = session.create_dataframe(
        [
            ["First feedback item"],
            ["Second feedback item"],
            ["Third feedback item"],
        ],
        schema=["feedback"],
    )

    # Don't specify output_column, should use default
    summary_df = df.ai.summarize_agg(input_column="feedback")

    # Check that default column name is used
    assert "AI_SUMMARIZE_AGG_OUTPUT" in summary_df.columns
    assert summary_df.count() == 1

    results = summary_df.collect()
    assert results[0]["AI_SUMMARIZE_AGG_OUTPUT"] is not None


def test_dataframe_ai_summarize_agg_error_handling(session):
    """Test error handling in DataFrame.ai.summarize_agg."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid input_column type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.summarize_agg(
            input_column=123,  # Invalid type
        )


def test_dataframe_ai_transcribe_basic(session, resources_path):
    """Test DataFrame.ai.transcribe with basic usage."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    test_files = TestFiles(resources_path)
    audio_local = test_files.test_audio_ogg
    _ = session.file.put(audio_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe([[f"@{stage_name}/audio.ogg"]], schema=["audio_path"])

    result_df = df.ai.transcribe(
        input_column=to_file(col("audio_path")),
        output_column="transcript",
    )

    assert result_df.columns == ["AUDIO_PATH", "TRANSCRIPT"]

    results = result_df.collect()
    assert len(results) == 1
    data = json.loads(results[0]["TRANSCRIPT"]) if results[0]["TRANSCRIPT"] else {}
    assert isinstance(data, dict)
    assert data.get("audio_duration", 0) > 100
    assert (data.get("text") or "").lower().find(
        "glad to see things are going well"
    ) >= 0


def test_dataframe_ai_transcribe_default_output_column(session, resources_path):
    """Test DataFrame.ai.transcribe with default output and word timestamps."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    audio_local = TestFiles(resources_path).test_audio_ogg
    _ = session.file.put(audio_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe([[f"@{stage_name}/audio.ogg"]], schema=["audio_path"])

    result_df = df.ai.transcribe(
        input_column=to_file(col("audio_path")),
        timestamp_granularity="word",
    )

    assert "AI_TRANSCRIBE_OUTPUT" in result_df.columns
    results = result_df.collect()
    data = (
        json.loads(results[0]["AI_TRANSCRIBE_OUTPUT"])
        if results[0]["AI_TRANSCRIBE_OUTPUT"]
        else {}
    )
    assert data.get("audio_duration", 0) > 0
    assert isinstance(data.get("segments", []), list) and len(data["segments"]) > 0
    assert all("start" in s and "end" in s for s in data["segments"])


def test_dataframe_ai_parse_document_basic(session, resources_path):
    """Test DataFrame.ai.parse_document OCR on a PDF document."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    file_local = TestFiles(resources_path).test_doc_pdf
    _ = session.file.put(file_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe([[f"@{stage_name}/doc.pdf"]], schema=["file_path"])

    result_df = df.ai.parse_document(
        input_column=to_file(col("file_path")),
        output_column="parsed",
        mode="OCR",
    )

    assert result_df.columns == ["FILE_PATH", "PARSED"]

    results = result_df.collect()
    data = json.loads(results[0]["PARSED"]) if results[0]["PARSED"] else {}
    assert isinstance(data, dict)
    assert "content" in data and isinstance(data["content"], str)
    assert isinstance(data.get("metadata", {}), dict)
    if "metadata" in data and "pageCount" in data["metadata"]:
        assert data["metadata"].get("pageCount", 0) >= 3


def test_dataframe_ai_parse_document_default_output_column(session, resources_path):
    """Test DataFrame.ai.parse_document default output with page splitting."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    file_local = TestFiles(resources_path).test_doc_pdf
    _ = session.file.put(file_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe([[f"@{stage_name}/doc.pdf"]], schema=["file_path"])

    result_df = df.ai.parse_document(
        input_column=to_file(col("file_path")),
        page_split=True,
    )

    assert "AI_PARSE_DOCUMENT_OUTPUT" in result_df.columns
    results = result_df.collect()
    data = (
        json.loads(results[0]["AI_PARSE_DOCUMENT_OUTPUT"])
        if results[0]["AI_PARSE_DOCUMENT_OUTPUT"]
        else {}
    )
    assert isinstance(data, dict)
    assert isinstance(data.get("pages", []), list) and len(data["pages"]) >= 1
    first_page = data["pages"][0]
    assert (
        isinstance(first_page, dict)
        and "index" in first_page
        and "content" in first_page
    )


def test_dataframe_ai_extract_text_basic(session):
    """Test DataFrame.ai.extract with text input and dict response format."""
    df = session.create_dataframe(
        [
            ["John Smith lives in San Francisco"],
            ["Alice Johnson works in Seattle"],
        ],
        schema=["text"],
    )

    result_df = df.ai.extract(
        input_column="text",
        response_format={
            "name": "What is the first name?",
            "city": "What city is mentioned?",
        },
        output_column="extracted",
    )

    assert result_df.columns == ["TEXT", "EXTRACTED"]

    results = result_df.collect(_emit_ast=False)
    assert len(results) == 2
    text_to_response = {}
    for row in results:
        assert row["EXTRACTED"] is not None
        data = json.loads(row["EXTRACTED"]) if row["EXTRACTED"] else {}
        assert isinstance(data, dict) and "response" in data
        text_to_response[row["TEXT"]] = data["response"]

    assert text_to_response["John Smith lives in San Francisco"]["name"] == "John"
    assert (
        text_to_response["John Smith lives in San Francisco"]["city"] == "San Francisco"
    )
    assert text_to_response["Alice Johnson works in Seattle"]["name"] == "Alice"
    assert text_to_response["Alice Johnson works in Seattle"]["city"] == "Seattle"


def test_dataframe_ai_extract_default_output_column(session):
    """Test DataFrame.ai.extract uses default output column name."""
    df = session.create_dataframe([["Bob lives in Denver"]], schema=["text"])

    result_df = df.ai.extract(
        input_column="text",
        response_format=[
            ["person", "What is the first name?"],
            ["location", "What city is mentioned?"],
        ],
    )

    assert "AI_EXTRACT_OUTPUT" in result_df.columns
    results = result_df.collect(_emit_ast=False)
    data = (
        json.loads(results[0]["AI_EXTRACT_OUTPUT"])
        if results[0]["AI_EXTRACT_OUTPUT"]
        else {}
    )
    assert isinstance(data, dict) and isinstance(data.get("response", {}), dict)
    assert data["response"]["person"] == "Bob"
    assert data["response"]["location"] == "Denver"


def test_dataframe_ai_extract_file(session, resources_path):
    """Test DataFrame.ai.extract on a staged PDF file."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    file_local = TestFiles(resources_path).test_invoice_pdf
    _ = session.file.put(file_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe(
        [[f"@{stage_name}/invoice.pdf"]], schema=["file_path"]
    )

    result_df = df.ai.extract(
        input_column=to_file(col("file_path")),
        response_format=[
            ["date", "What is the invoice date?"],
            ["amount", "What is the amount?"],
        ],
        output_column="info",
    )

    assert result_df.columns == ["FILE_PATH", "INFO"]
    results = result_df.collect(_emit_ast=False)
    data = json.loads(results[0]["INFO"]) if results[0]["INFO"] else {}
    assert isinstance(data, dict) and isinstance(data.get("response", {}), dict)
    assert data["response"]["date"] == "Nov 26, 2016"
    assert data["response"]["amount"] == "USD $950.00"


def test_dataframe_ai_extract_file_column_referenced_from_earlier_step_with_scores(
    session, resources_path
):
    """A FILE column computed in an earlier step and merely referenced later
    (by name, not as an inline to_file() call) must still route to AI_EXTRACT's
    file input, even when scores forces named-argument SQL."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    file_local = TestFiles(resources_path).test_invoice_pdf
    _ = session.file.put(file_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe(
        [[f"@{stage_name}/invoice.pdf"]], schema=["file_path"]
    )
    # The FILE value is computed here, one step before ai.extract() is called --
    # not passed as an inline to_file(...) expression at the call site.
    file_df = df.select(to_file(col("file_path")).alias("F"))

    result_df = file_df.ai.extract(
        input_column="F",
        response_format=[
            ["date", "What is the invoice date?"],
            ["amount", "What is the amount?"],
        ],
        scores=True,
        output_column="info",
    )

    results = result_df.collect(_emit_ast=False)
    data = json.loads(results[0]["INFO"]) if results[0]["INFO"] else {}
    assert isinstance(data, dict) and isinstance(data.get("response", {}), dict)
    assert data["response"]["date"] == "Nov 26, 2016"
    assert data["response"]["amount"] == "USD $950.00"
    assert "scoring" in data


def test_dataframe_ai_extract_file_column_referenced_from_earlier_step_with_config(
    session, resources_path
):
    """A FILE column from an earlier step must route correctly when config is supplied.

    config forces a named-argument SQL call; the fix keeps input and response_format
    positional so Snowflake's server-side FILE vs. TEXT overload resolution still works
    for FILE values that were computed upstream (not inline at the call site).
    """
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    file_local = TestFiles(resources_path).test_invoice_pdf
    _ = session.file.put(file_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe(
        [[f"@{stage_name}/invoice.pdf"]], schema=["file_path"]
    )
    # FILE value computed one step before ai.extract() -- not inline at the call site.
    file_df = df.select(to_file(col("file_path")).alias("F"))

    result_df = file_df.ai.extract(
        input_column="F",
        response_format=[
            ["date", "What is the invoice date?"],
            ["amount", "What is the amount?"],
        ],
        config={"scale_factor": 1.0},
        output_column="info",
    )

    results = result_df.collect(_emit_ast=False)
    data = json.loads(results[0]["INFO"]) if results[0]["INFO"] else {}
    assert isinstance(data, dict) and isinstance(data.get("response", {}), dict)
    assert data["response"]["date"] == "Nov 26, 2016"
    assert data["response"]["amount"] == "USD $950.00"


def test_dataframe_ai_extract_text_with_citation(session):
    """Test DataFrame.ai.extract with citation=True (and combined with scores=True)."""
    df = session.create_dataframe(
        [["John Smith lives in San Francisco."]], schema=["text"]
    )

    result_df = df.ai.extract(
        input_column="text",
        response_format={"city": "What city?"},
        citation=True,
        output_column="extracted",
    )
    results = result_df.collect(_emit_ast=False)
    data = json.loads(results[0]["EXTRACTED"]) if results[0]["EXTRACTED"] else {}
    assert isinstance(data, dict) and "response" in data
    assert data["response"]["city"] == "San Francisco"
    assert "citations" in data

    combined_df = df.ai.extract(
        input_column="text",
        response_format={"city": "What city?"},
        scores=True,
        citation=True,
        output_column="extracted",
    )
    combined_results = combined_df.collect(_emit_ast=False)
    combined_data = (
        json.loads(combined_results[0]["EXTRACTED"])
        if combined_results[0]["EXTRACTED"]
        else {}
    )
    assert isinstance(combined_data, dict) and "response" in combined_data
    assert "scoring" in combined_data
    assert "citations" in combined_data


def test_dataframe_ai_extract_file_column_referenced_from_earlier_step_with_citation(
    session, resources_path
):
    """A FILE column computed in an earlier step must still route to AI_EXTRACT's
    file input when citation is supplied as a trailing named SQL argument."""
    stage_name = Utils.random_stage_name()
    _ = session.sql(
        f"CREATE OR REPLACE TEMP STAGE {stage_name} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    file_local = TestFiles(resources_path).test_invoice_pdf
    _ = session.file.put(file_local, f"@{stage_name}", auto_compress=False)

    df = session.create_dataframe(
        [[f"@{stage_name}/invoice.pdf"]], schema=["file_path"]
    )
    file_df = df.select(to_file(col("file_path")).alias("F"))

    result_df = file_df.ai.extract(
        input_column="F",
        response_format=[
            ["date", "What is the invoice date?"],
            ["amount", "What is the amount?"],
        ],
        citation=True,
        output_column="info",
    )

    results = result_df.collect(_emit_ast=False)
    data = json.loads(results[0]["INFO"]) if results[0]["INFO"] else {}
    assert isinstance(data, dict) and isinstance(data.get("response", {}), dict)
    assert data["response"]["date"] == "Nov 26, 2016"
    assert data["response"]["amount"] == "USD $950.00"
    assert "citations" in data


def test_dataframe_ai_extract_error_handling(session):
    """Test error handling in DataFrame.ai.extract."""
    df = session.create_dataframe([["text"]], schema=["col"])
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.extract(
            input_column=123,  # Invalid type
            response_format={"a": "What is a?"},
        )
    with pytest.raises(TypeError, match="'citation' must be a bool"):
        df.ai.extract(
            input_column="col",
            response_format={"a": "What is a?"},
            citation="true",
        )


def test_dataframe_ai_count_tokens_basic(session):
    """Test DataFrame.ai.count_tokens with basic usage."""
    # Create a DataFrame with text data
    df = session.create_dataframe(
        [
            ["What is a large language model?"],
            ["Explain quantum computing in simple terms."],
            [
                "This is a much longer text with many more words to demonstrate token counting accurately."
            ],
        ],
        schema=["text"],
    )

    # Count tokens using llama3.1-70b model
    result_df = df.ai.count_tokens(
        "ai_complete",
        prompt="text",
        model="llama3.1-70b",
        output_column="token_count",
    )

    # Verify results. Exact token counts depend on the underlying tokenizer/model
    # version, so only assert that each count is positive and the longest text
    # has the most tokens, rather than pinning to exact literal counts.
    results = [row["TOKEN_COUNT"] for row in result_df.select("token_count").collect()]
    assert len(results) == 3
    assert all(count > 0 for count in results)
    assert results[2] > results[0] and results[2] > results[1]


def test_dataframe_ai_count_tokens_default_output_column(session):
    """Test DataFrame.ai.count_tokens with default output column name."""
    df = session.create_dataframe([["Sample text for counting"]], schema=["text"])

    # Don't specify output_column, should use default
    result_df = df.ai.count_tokens(
        "ai_complete",
        prompt="text",
        model="llama3.1-8b",
    )

    results = result_df.collect()
    assert len(results) == 1
    # Exact token count depends on the underlying tokenizer/model version.
    assert results[0]["COUNT_TOKENS_OUTPUT"] > 0


def test_dataframe_ai_count_tokens_function_name(session):
    """Test DataFrame.ai.count_tokens with ai_embed and an embed model."""
    df = session.create_dataframe(
        [["What is a large language model?"]], schema=["text"]
    )

    result_df = df.ai.count_tokens(
        "ai_embed",
        prompt="text",
        model="snowflake-arctic-embed-l-v2.0",
        output_column="token_count",
    )
    results = result_df.collect()
    assert len(results) == 1
    assert results[0]["TOKEN_COUNT"] > 0


def test_dataframe_ai_count_tokens_no_model(session):
    """Test DataFrame.ai.count_tokens for functions that don't require a model."""
    df = session.create_dataframe([["I love this product!"]], schema=["text"])

    result_df = df.ai.count_tokens(
        "ai_sentiment",
        prompt="text",
        output_column="token_count",
    )
    results = result_df.collect()
    assert len(results) == 1
    assert results[0]["TOKEN_COUNT"] > 0


def test_dataframe_ai_count_tokens_error_handling(session):
    """Test error handling in DataFrame.ai.count_tokens."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid prompt type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.count_tokens(
            "ai_complete",
            prompt=123,  # Invalid type
            model="llama3.1-70b",
        )


def test_dataframe_ai_split_text_markdown_header_basic(session):
    """Test DataFrame.ai.split_text_markdown_header with basic usage."""
    # Create a DataFrame with Markdown text
    markdown_text = """# Introduction
This is the introduction section with some general information about the topic.

## Background
Here we provide background context about the topic. This section contains important details.

### Details
Some detailed information goes here with specific examples.

## Methods
Description of methods used in the analysis.

# Conclusion
Final thoughts and summary of the findings."""

    df = session.create_dataframe(
        [[markdown_text]],
        schema=["document"],
    )

    # Split the markdown document
    result_df = df.ai.split_text_markdown_header(
        text_to_split="document",
        headers_to_split_on={"#": "h1", "##": "h2", "###": "h3"},
        chunk_size=50,
        overlap=10,
        output_column="chunks",
    )

    # Verify results
    results = result_df.select("chunks").collect()
    chunks = json.loads(results[0][0])
    assert chunks == [
        {
            "chunk": "This is the introduction section with some general",
            "headers": {"h1": "Introduction"},
        },
        {
            "chunk": "general information about the topic.",
            "headers": {"h1": "Introduction"},
        },
        {
            "chunk": "Here we provide background context about the",
            "headers": {"h1": "Introduction", "h2": "Background"},
        },
        {
            "chunk": "about the topic. This section contains important",
            "headers": {"h1": "Introduction", "h2": "Background"},
        },
        {
            "chunk": "important details.",
            "headers": {"h1": "Introduction", "h2": "Background"},
        },
        {
            "chunk": "Some detailed information goes here with specific",
            "headers": {"h1": "Introduction", "h2": "Background", "h3": "Details"},
        },
        {
            "chunk": "specific examples.",
            "headers": {"h1": "Introduction", "h2": "Background", "h3": "Details"},
        },
        {
            "chunk": "Description of methods used in the analysis.",
            "headers": {"h1": "Introduction", "h2": "Methods"},
        },
        {
            "chunk": "Final thoughts and summary of the findings.",
            "headers": {"h1": "Conclusion"},
        },
    ]


def test_dataframe_ai_split_text_markdown_header_default_output(session):
    """Test DataFrame.ai.split_text_markdown_header with default output column."""
    df = session.create_dataframe(
        [["# Header\nContent"]],
        schema=["doc"],
    )

    # Don't specify output_column, should use default
    result_df = df.ai.split_text_markdown_header(
        text_to_split="doc",
        headers_to_split_on={"#": "h1"},
        chunk_size=20,
    )

    results = result_df.select("SPLIT_TEXT_MARKDOWN_HEADER_OUTPUT").collect()
    chunks = json.loads(results[0][0])
    assert chunks == [{"chunk": "Content", "headers": {"h1": "Header"}}]


def test_dataframe_ai_split_text_markdown_header_error_handling(session):
    """Test error handling in DataFrame.ai.split_text_markdown_header."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid text_to_split type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.split_text_markdown_header(
            text_to_split=123,  # Invalid type
            headers_to_split_on={"#": "h1"},
            chunk_size=20,
        )


def test_dataframe_ai_split_text_recursive_character_basic(session):
    """Test DataFrame.ai.split_text_recursive_character with basic usage."""
    long_text = """This is a long document with multiple sentences. It contains various information
that needs to be split into smaller chunks for processing.

Another paragraph here with more content. The recursive splitter will try different
separators to create appropriately sized chunks.

Final paragraph with concluding remarks."""

    df = session.create_dataframe(
        [[long_text]],
        schema=["text"],
    )

    # Split the text recursively
    result_df = df.ai.split_text_recursive_character(
        text_to_split="text",
        format="none",
        chunk_size=50,
        overlap=10,
        output_column="chunks",
    )

    # Verify results
    results = result_df.select("chunks").collect()
    chunks = json.loads(results[0][0])
    assert chunks == [
        "This is a long document with multiple sentences.",
        "It contains various information",
        "that needs to be split into smaller chunks for",
        "for processing.",
        "Another paragraph here with more content. The",
        "The recursive splitter will try different",
        "separators to create appropriately sized chunks.",
        "Final paragraph with concluding remarks.",
    ]


def test_dataframe_ai_split_text_recursive_character_markdown_format(session):
    """Test DataFrame.ai.split_text_recursive_character with markdown format."""
    markdown_text = """# Main Title

This is the introduction paragraph with some text.

## Section 1

Content for section 1 goes here.

```python
def hello():
    print("Hello, World!")
```

## Section 2

More content in section 2.

| Column 1 | Column 2 |
|----------|----------|
| Data 1   | Data 2   |"""

    df = session.create_dataframe(
        [[markdown_text]],
        schema=["content"],
    )

    # Split with markdown format
    result_df = df.ai.split_text_recursive_character(
        text_to_split=col("content"),
        format="markdown",
        chunk_size=40,
        overlap=5,
        output_column="md_chunks",
    )

    # Verify results
    results = result_df.select("md_chunks").collect()
    chunks = json.loads(results[0][0])
    assert chunks == [
        "# Main Title",
        "This is the introduction paragraph with",
        "with some text.",
        "## Section 1",
        "Content for section 1 goes here.",
        "```python\ndef hello():",
        'print("Hello, World!")',
        "```",
        "## Section 2",
        "More content in section 2.",
        "| Column 1 | Column 2 |",
        "|----------|----------|",
        "| Data 1   | Data 2   |",
    ]


def test_dataframe_ai_split_text_recursive_character_custom_separators(session):
    """Test DataFrame.ai.split_text_recursive_character with custom separators."""
    code_text = """def function_one():
    # First function
    return 1

def function_two():
    # Second function
    return 2

def function_three():
    # Third function
    return 3"""

    df = session.create_dataframe(
        [[code_text]],
        schema=["code"],
    )

    # Split with custom separators for code
    result_df = df.ai.split_text_recursive_character(
        text_to_split="code",
        format="none",
        chunk_size=35,
        separators=["\n\n", "\n", "    ", " ", ""],
        output_column="code_chunks",
    )

    # Verify results
    results = result_df.select("code_chunks").collect()
    chunks = json.loads(results[0][0])
    assert chunks == [
        "def function_one():",
        "# First function\n    return 1",
        "def function_two():",
        "# Second function\n    return 2",
        "def function_three():",
        "# Third function\n    return 3",
    ]


def test_dataframe_ai_split_text_recursive_character_default_output(session):
    """Test DataFrame.ai.split_text_recursive_character with default output column."""
    df = session.create_dataframe(
        [["Short text to split"]],
        schema=["text"],
    )

    # Don't specify output_column, should use default
    result_df = df.ai.split_text_recursive_character(
        text_to_split="text",
        format="none",
        chunk_size=10,
    )

    # Verify results
    results = result_df.select("SPLIT_TEXT_RECURSIVE_CHARACTER_OUTPUT").collect()
    chunks = json.loads(results[0][0])
    assert chunks == ["Short text", "to split"]


def test_dataframe_ai_split_text_recursive_character_error_handling(session):
    """Test error handling in DataFrame.ai.split_text_recursive_character."""
    df = session.create_dataframe([["test"]], schema=["text"])

    # Test invalid text_to_split type
    with pytest.raises(TypeError, match="expected Column or str"):
        df.ai.split_text_recursive_character(
            text_to_split=123,  # Invalid type
            format="none",
            chunk_size=10,
        )


def test_ai_complete_response_format_with_special_quotes(session):
    """Test that ai_complete handles single and double quotes in response_format dict values."""
    response_format = {
        "type": "json",
        "schema": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "A person's name ' with single quote ''",
                }
            },
            "required": ["name"],
        },
    }

    df = session.range(1).select(
        ai_complete(
            model="llama3.1-8b",
            prompt="My name is 'Ali'",
            response_format=response_format,
        ).alias("result")
    )
    assert "name" in json.loads(df.collect()[0][0])

    response_format = {
        "type": "json",
        "schema": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": 'A person\'s "first name" from the text',
                }
            },
            "required": ["name"],
        },
    }

    df = session.range(1).select(
        ai_complete(
            model="llama3.1-8b",
            prompt="My name is Ali",
            response_format=response_format,
        ).alias("result")
    )
    assert "name" in json.loads(df.collect()[0][0])


def _ai_extract_supported(session):
    """Return True if the test account can run ai_extract.

    AI functions may not be enabled on every test account. We probe with a
    trivial call; any failure (feature disabled, role/region restrictions, etc.)
    means we cannot exercise the live integ path and the caller should skip. The
    unit-level SQL assertions in tests/unit/test_function.py cover the escaping
    behavior regardless.
    """
    try:
        session.range(1).select(
            ai_extract("John lives in Denver", {"city": "What city?"}).alias("r")
        ).collect(_emit_ast=False)
        return True
    except Exception:
        return False


def test_ai_extract_apostrophe_question_runs(session):
    """A question containing an apostrophe must produce valid SQL and not raise
    a SQL syntax error (previously the apostrophe was not escaped)."""
    if not _ai_extract_supported(session):
        pytest.skip("ai_extract not runnable on this account")

    df = session.create_dataframe(
        [["John Smith's contract was signed in Paris"]], schema=["text"]
    )
    result_df = df.select(
        ai_extract(
            col("text"),
            {"name": "What is the employee's last name?"},
        ).alias("extracted")
    )
    # The key assertion: the query plans and executes without a SQL syntax error.
    results = result_df.collect(_emit_ast=False)
    assert len(results) == 1
    assert results[0]["EXTRACTED"] is not None
    data = json.loads(results[0]["EXTRACTED"])
    assert isinstance(data, dict) and "response" in data


def test_ai_extract_special_characters_in_question_runs(session):
    """A question value with single quotes, a backslash, parentheses, a comma
    and a trailing "--" must be escaped and kept inside one string literal, so
    the query produces a single output column and executes without error."""
    if not _ai_extract_supported(session):
        pytest.skip("ai_extract not runnable on this account")

    response_format = {"q": "what's the user's name? (v2) -- note \"x\""}
    df = session.create_dataframe([["some harmless document text"]], schema=["text"])
    result_df = df.select(ai_extract(col("text"), response_format).alias("extracted"))

    # Exactly one output column: the value stays inside the object literal.
    assert result_df.columns == ["EXTRACTED"]
    results = result_df.collect(_emit_ast=False)
    assert len(results) == 1
    if results[0]["EXTRACTED"] is not None:
        data = json.loads(results[0]["EXTRACTED"])
        assert isinstance(data, dict)


def test_dataframe_ai_extract_apostrophe_question_runs(session):
    """DataFrame.ai.extract wrapper: apostrophe question runs without error."""
    if not _ai_extract_supported(session):
        pytest.skip("ai_extract not runnable on this account")

    df = session.create_dataframe([["Maria O'Brien works in Dublin"]], schema=["text"])
    result_df = df.ai.extract(
        input_column="text",
        response_format={"name": "What is the person's last name?"},
        output_column="extracted",
    )
    assert result_df.columns == ["TEXT", "EXTRACTED"]
    results = result_df.collect(_emit_ast=False)
    assert len(results) == 1
    assert results[0]["EXTRACTED"] is not None


# ── ai_count_tokens standalone function ─────────────────────────────────────


def test_ai_count_tokens_basic(session):
    """Test standalone ai_count_tokens function."""
    from snowflake.snowpark.functions import ai_count_tokens

    df = session.range(1).select(
        ai_count_tokens(
            "ai_complete", "What is a large language model?", model="llama3.1-70b"
        ).alias("tokens")
    )
    result = df.collect()[0][0]
    assert isinstance(result, int) and result > 0


def test_ai_count_tokens_no_model(session):
    """Test ai_count_tokens for functions that don't require a model."""
    from snowflake.snowpark.functions import ai_count_tokens

    df = session.range(1).select(
        ai_count_tokens("ai_sentiment", "I love this product!").alias("tokens")
    )
    result = df.collect()[0][0]
    assert isinstance(result, int) and result > 0


def test_ai_count_tokens_column_input(session):
    """Test ai_count_tokens with a column reference."""
    from snowflake.snowpark.functions import ai_count_tokens

    df = session.create_dataframe(
        [["Hello world"], ["A longer sentence with more tokens here"]],
        schema=["text"],
    )
    result_df = df.select(
        ai_count_tokens("ai_complete", col("text"), model="llama3.1-8b").alias("tokens")
    )
    results = result_df.collect()
    assert len(results) == 2
    assert all(r[0] > 0 for r in results)
    # Longer text should have more tokens
    assert results[1][0] > results[0][0]


# ── ai_redact standalone function ────────────────────────────────────────────


def test_ai_redact_basic(session):
    """Test standalone ai_redact replaces PII with placeholders."""
    from snowflake.snowpark.functions import ai_redact

    df = session.range(1).select(
        ai_redact("John Smith lives at 123 Main St").alias("redacted")
    )
    result = df.collect()[0][0]
    assert isinstance(result, str)
    assert "[NAME]" in result or "[ADDRESS]" in result


def test_ai_redact_with_categories(session):
    """Test ai_redact targeting specific PII categories."""
    from snowflake.snowpark.functions import ai_redact

    df = session.range(1).select(
        ai_redact("Call John at 555-1234", categories=["PHONE_NUMBER"]).alias(
            "redacted"
        )
    )
    result = df.collect()[0][0]
    assert isinstance(result, str)
    assert "[PHONE_NUMBER]" in result


def _assert_ai_redact_detect_spans(value):
    """Detect mode is an ARRAY of spans, or a legacy OBJECT with a spans field."""
    parsed = json.loads(value) if isinstance(value, str) else value
    if isinstance(parsed, dict) and "spans" in parsed:
        parsed = parsed["spans"]
    assert isinstance(parsed, list) and parsed
    assert {"category", "start", "end", "text"} <= set(parsed[0])


def test_assert_ai_redact_detect_spans_accepts_array_and_legacy_object():
    span = {"category": "NAME", "start": 0, "end": 4, "text": "John"}
    _assert_ai_redact_detect_spans([span])
    _assert_ai_redact_detect_spans({"spans": [span]})
    _assert_ai_redact_detect_spans(json.dumps([span]))
    _assert_ai_redact_detect_spans(json.dumps({"spans": [span]}))


def test_ai_redact_detect_mode(session):
    """Test ai_redact in detect mode returns span metadata."""
    from snowflake.snowpark.functions import ai_redact

    df = session.range(1).select(
        ai_redact("Contact Alice at alice@example.com", mode="detect").alias("spans")
    )
    _assert_ai_redact_detect_spans(df.collect()[0][0])


def test_ai_redact_column_input(session):
    """Test ai_redact with a column reference."""
    from snowflake.snowpark.functions import ai_redact

    df = session.create_dataframe(
        [["Bob Smith, bob@example.com"], ["No PII here"]],
        schema=["text"],
    )
    result_df = df.select(ai_redact(col("text")).alias("redacted"))
    results = result_df.collect()
    assert len(results) == 2
    assert isinstance(results[0][0], str)


# ── df.ai.redact ─────────────────────────────────────────────────────────────


def test_dataframe_ai_redact_basic(session):
    """Test DataFrame.ai.redact basic redaction."""
    df = session.create_dataframe(
        [
            ["Alice Johnson, alice@example.com, 555-0100"],
            ["Bob Smith, 123 Main St, SSN 000-00-0000"],
        ],
        schema=["text"],
    )
    result_df = df.ai.redact(input_column="text", output_column="redacted_text")
    results = result_df.collect()
    assert len(results) == 2
    assert any("[NAME]" in row["REDACTED_TEXT"] for row in results)


def test_dataframe_ai_redact_detect_mode(session):
    """Test DataFrame.ai.redact in detect mode."""
    df = session.create_dataframe(
        [["Call John at 555-1234"]],
        schema=["text"],
    )
    result_df = df.ai.redact(input_column="text", mode="detect", output_column="pii")
    _assert_ai_redact_detect_spans(result_df.collect()[0]["PII"])


def test_dataframe_ai_redact_with_categories(session):
    """Test DataFrame.ai.redact with specific categories."""
    df = session.create_dataframe(
        [["Email: alice@example.com, Phone: 555-0100"]],
        schema=["text"],
    )
    result_df = df.ai.redact(
        input_column="text", categories=["EMAIL"], output_column="redacted"
    )
    results = result_df.collect()
    assert "[EMAIL]" in results[0]["REDACTED"]


def test_dataframe_ai_redact_default_output_column(session):
    """Test DataFrame.ai.redact uses default output column name."""
    df = session.create_dataframe([["John Smith"]], schema=["text"])
    result_df = df.ai.redact(input_column="text")
    assert "AI_REDACT_OUTPUT" in result_df.columns


# ── ai_multi_embed standalone function ───────────────────────────────────────


@pytest.mark.xfail(
    reason="AI_MULTI_EMBED is not yet enabled in the test account (Unknown function error)",
    strict=False,
)
def test_ai_multi_embed_basic(session, resources_path):
    """Test standalone ai_multi_embed with an image file."""
    from snowflake.snowpark.functions import ai_multi_embed, to_file

    _ = session.sql(
        "CREATE OR REPLACE TEMP STAGE mystage ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    _ = session.file.put(f"{resources_path}/dog.jpg", "@mystage", auto_compress=False)

    df = session.range(1).select(
        ai_multi_embed(
            "twelvelabs-marengo-embed-3-0", to_file("@mystage/dog.jpg")
        ).alias("emb")
    )
    result = df.collect()[0][0]
    assert result["error"] is None
    assert len(result["value"]) > 0


# ── df.ai.multi_embed ────────────────────────────────────────────────────────


@pytest.mark.xfail(
    reason="AI_MULTI_EMBED is not yet enabled in the test account (Unknown function error)",
    strict=False,
)
def test_dataframe_ai_multi_embed_basic(session, resources_path):
    """Test DataFrame.ai.multi_embed with image files."""
    _ = session.sql(
        "CREATE OR REPLACE TEMP STAGE mystage ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    _ = session.file.put(f"{resources_path}/dog.jpg", "@mystage", auto_compress=False)

    df = session.read.file("@mystage")
    result_df = df.ai.multi_embed(
        input_column="file",
        model="twelvelabs-marengo-embed-3-0",
        output_column="multimodal_vector",
    )
    results = result_df.collect()
    assert len(results) > 0
    assert results[0]["MULTIMODAL_VECTOR"]["error"] is None


@pytest.mark.xfail(
    reason="AI_MULTI_EMBED is not yet enabled in the test account (Unknown function error)",
    strict=False,
)
def test_dataframe_ai_multi_embed_default_output_column(session, resources_path):
    """Test DataFrame.ai.multi_embed uses default output column name."""
    _ = session.sql(
        "CREATE OR REPLACE TEMP STAGE mystage ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
    ).collect()
    _ = session.file.put(f"{resources_path}/dog.jpg", "@mystage", auto_compress=False)

    df = session.read.file("@mystage")
    result_df = df.ai.multi_embed(
        input_column="file",
        model="twelvelabs-marengo-embed-3-0",
    )
    assert "AI_MULTI_EMBED_OUTPUT" in result_df.columns


# ── return_error_details ─────────────────────────────────────────────────────


def test_ai_sentiment_return_error_details(session):
    """AI_SENTIMENT with return_error_details=True returns an OBJECT with value/error."""
    from snowflake.snowpark.functions import ai_sentiment

    df = session.range(1).select(
        ai_sentiment("I love this product!", return_error_details=True).alias("out")
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed


@pytest.mark.xfail(
    reason="AI_CLASSIFY return_error_details named argument is not yet supported on Azure",
    strict=False,
)
def test_ai_classify_return_error_details(session):
    """AI_CLASSIFY with return_error_details=True (no config) returns OBJECT with value/error."""
    from snowflake.snowpark.functions import ai_classify

    df = session.range(1).select(
        ai_classify(
            "penguin", ["bird", "mammal", "fish"], return_error_details=True
        ).alias("out")
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed


def test_ai_redact_return_error_details(session):
    """AI_REDACT with return_error_details=True (no categories, no mode) returns OBJECT."""
    from snowflake.snowpark.functions import ai_redact

    df = session.range(1).select(
        ai_redact("John Smith at 555-1234", return_error_details=True).alias("out")
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed


@pytest.mark.xfail(
    RUNNING_ON_JENKINS,
    reason="AI_FILTER return_error_details overload not yet rolled out on this deployment",
    strict=False,
)
def test_ai_filter_return_error_details(session):
    """AI_FILTER (text overload) with return_error_details=True returns OBJECT with value/error."""
    from snowflake.snowpark.functions import ai_filter

    df = session.range(1).select(
        ai_filter("Is Paris the capital of France?", return_error_details=True).alias(
            "out"
        )
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed


def test_ai_count_tokens_return_error_details(session):
    """AI_COUNT_TOKENS with return_error_details=True returns OBJECT with value/error."""
    from snowflake.snowpark.functions import ai_count_tokens

    df = session.range(1).select(
        ai_count_tokens(
            "ai_complete",
            "What is a large language model?",
            model="llama3.1-70b",
            return_error_details=True,
        ).alias("out")
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed


def test_dataframe_ai_count_tokens_return_error_details(session):
    """DataFrame.ai.count_tokens with return_error_details=True returns OBJECT with value/error."""
    df = session.create_dataframe(
        [["What is a large language model?"]], schema=["text"]
    )
    result_df = df.ai.count_tokens(
        "ai_complete",
        prompt="text",
        model="llama3.1-70b",
        output_column="out",
        return_error_details=True,
    )
    result = result_df.collect()[0]["OUT"]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed
    assert parsed["error"] is None
    assert parsed["value"] > 0


def test_ai_complete_return_error_details(session):
    """AI_COMPLETE with return_error_details=True returns OBJECT with value/error."""
    from snowflake.snowpark.functions import ai_complete

    df = session.range(1).select(
        ai_complete(
            "llama3.1-8b",
            "Say hello in one word.",
            return_error_details=True,
        ).alias("out")
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed
    assert parsed["error"] is None


def test_ai_translate_return_error_details(session):
    """AI_TRANSLATE with return_error_details=True returns OBJECT with value/error."""
    from snowflake.snowpark.functions import ai_translate

    df = session.range(1).select(
        ai_translate("Hello world", "en", "de", return_error_details=True).alias("out")
    )
    result = df.collect()[0][0]
    parsed = json.loads(result) if isinstance(result, str) else result
    assert "value" in parsed and "error" in parsed
    assert parsed["error"] is None
