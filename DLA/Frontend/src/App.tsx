import { Routes, Route } from "react-router-dom"

import Connection from "./pages/connection"
import SourceMapper from "./pages/SourceMapper"

function App() {

  return (

    <Routes>

      <Route path="/" element={<Connection />} />

      <Route path="/mapper" element={<SourceMapper />} />

    </Routes>

  )

}

export default App