import express from 'express';
import cors from 'cors';
import bodyParser from 'body-parser';
import { ApolloServer } from '@apollo/server';
import { expressMiddleware } from '@apollo/server/express4';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import restRouter from './rest/index.js';
import { typeDefs, resolvers } from './graphql/index.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);


async function startServer() {
  const app = express();
  const PORT = process.env.PORT || 3000;

  app.use(cors());
  app.use(bodyParser.json());

  // Mount REST Router
  app.use('/api', restRouter);

  // Initialize Apollo GraphQL Server
  const server = new ApolloServer({
    typeDefs,
    resolvers,
  });

  await server.start();

  // Mount Apollo Server Express middleware
  app.use('/graphql', expressMiddleware(server));

  // Serve Dashboard Static Files
  app.use(express.static(join(__dirname, '../public')));

  // Health check endpoint
  app.get('/health', (req, res) => {
    res.json({ status: 'OK' });
  });

  app.listen(PORT, () => {
    console.log(`API Gateway: Developer Dashboard & Saga Console running on http://localhost:${PORT}`);
    console.log(`API Gateway: Express REST server running on http://localhost:${PORT}/api`);
    console.log(`API Gateway: Apollo GraphQL server running on http://localhost:${PORT}/graphql`);
  });
}

startServer().catch((error) => {
  console.error('API Gateway: Failed to start server:', error);
});
