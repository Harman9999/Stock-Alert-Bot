#AI-powered Discord bot
##- Functionalities
 - set stock/crypto alerts
 - check prices
 - AI-powered news
##How the AI-powered News Works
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


##Displaying stock/crypto price via user entering: /price [ticker]
<img width="500" height="500" alt="Screenshot 2026-12-14 111025" src="https://github.com/user-attachments/assets/05d3cf66-3c4a-4913-8386-99ce403ff76c" />

##The bot DMs the user if they set a stock/crypto alert
<img width="500" height="500" alt="Screenshot 2026-12-14 111057" src="https://github.com/user-attachments/assets/93d2fb9a-7f5c-4832-897f-1d6add30a6ae" />

##The User is able to enable the news alerts or disable them while being able to set the importance threshold, polling interval, and the daily AI limit
<img width="500" height="500" alt="Screenshot 2026-12-14 111031" src="https://github.com/user-attachments/assets/4cdd0180-04f8-4a8b-9091-bf292d55e94b" />

##Displaying a live news alert filtered and analyzed by AI
<img width="500" height="500" alt="Screenshot 2026-12-14 111013" src="https://github.com/user-attachments/assets/aefb4ea0-73e2-4c7f-b7bc-e6ba34a96893" />

##Technologies used for this project 
Python, Discord.py, OpenAI API, SQLite, Finnhub API, Coindesk RSS, and Alpaca API.
