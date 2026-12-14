# AI-powered Discord bot
## - Functionalities
 - set stock/crypto alerts
 - check prices
 - AI-powered news
## How the AI-powered News Works
The news that the bot provides is made by taking multiple
articles from different sources via API and then sorting them through
a program I made with Python. The sorted articles are then sent to
the AI to determine the sentiment of the news, indicating whether
it is bullish or bearish, to assess the importance of the news on a
scale of 1 to 10, and finally to identify the stocks or cryptocurrencies
affected by it. I sort the news out in my program before I send it to
the AI because it costs money to go through all of the articles, and
it can be inefficient if the same article or a non-trustworthy source
is pulled; with the help of this program, it removes any extra costs,
keeping the news clean and efficient. 


## Displaying stock/crypto price via user entering: /price [ticker]
- <img width="406" height="242" alt="Screenshot 2026-12-14 111025" src="https://github.com/user-attachments/assets/58008397-41d4-4121-bf2e-be03c1711e7a" />


## The bot DMs the user if they set a stock/crypto alert
- <img width="526" height="319" alt="Screenshot 2026-12-14 111057" src="https://github.com/user-attachments/assets/328ef861-6829-4889-8788-e17e70105f64" />


## The User is able to enable the news alerts or disable them while being able to set the importance threshold, polling interval, and the daily AI limit
- <img width="560" height="210" alt="Screenshot 2026-12-14 111031" src="https://github.com/user-attachments/assets/bbb89afc-b51c-42ed-b3fe-89a0e35afcde" />


## Displaying a live news alert filtered and analyzed by AI
- <img width="564" height="434" alt="Screenshot 2026-12-14 111013" src="https://github.com/user-attachments/assets/def65571-c6ab-45ea-87c2-e2d94619b8be" />


## Technologies used for this project 
Python, Discord.py, OpenAI API, SQLite, Finnhub API, Coindesk RSS, and Alpaca API.
